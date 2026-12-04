"""Who may read a dataset: everyone the instance lets read, or only its named readers (CLIM-1482).

A dataset is unrestricted unless an operator restricts it. A restricted dataset is read only by
operators and by the principals its policy lists (`token:<id>`, `oidc:<issuer>#<subject>`, as
`GET /me` names them). Anyone else sees its id and title, in the catalog and the listings, and is
refused everything else: 401 before signing in, 403 after (`refusal`). The policy belongs to the
dataset id, so every version, sync and republish of the dataset keeps it. It is stored beside the
records, in `artifacts/access.json`, and only restricted datasets have an entry.

Reads are checked against the reader of the work being done (`current_reader`): the caller of the
request being handled, the owner of a batch job (`reading_as`), or no one, which stands for the
instance's own work, such as the scheduler, the pipeline runner and the catalog writer, and reads
everything. `docs/authentication.md` ("Private data") explains the whole rule.
"""

from __future__ import annotations

import json
import re
import threading
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Literal, cast

from fastapi import HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator

from open_geo_service import storage
from open_geo_service.auth.tokens import ANONYMOUS, Principal, Tier, authentication_on
from open_geo_service.ingestions.schemas import ArtifactRecord
from open_geo_service.publications.services import managed_dataset_id_for
from open_geo_service.shared.persistence import index_lock

ACCESS_FILE = "access.json"

# A principal id as `GET /me` gives it: a named token or a person at an OIDC issuer.
_PRINCIPAL_ID = re.compile(r"^(token:[A-Za-z0-9][A-Za-z0-9_-]*|oidc:[^#\s]+#[^\s]+)$")


class DatasetAccess(BaseModel):
    """A dataset's access policy, as `PUT /datasets/{dataset_id}/access` takes and returns it."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["unrestricted", "restricted"] = Field(
        description=(
            "`unrestricted` follows the instance's read policy; `restricted` admits only operators and `readers`."
        )
    )
    readers: list[str] = Field(
        default_factory=list,
        description="Principal ids, as `GET /me` names them, who may read a restricted dataset. Empty: operators only.",
    )

    @field_validator("readers")
    @classmethod
    def _principal_ids(cls, readers: list[str]) -> list[str]:
        for reader in readers:
            if not _PRINCIPAL_ID.match(reader):
                raise ValueError(f"'{reader}' is not a principal id such as token:<id> or oidc:<issuer>#<subject>")
        return sorted(set(readers))


UNRESTRICTED = DatasetAccess(mode="unrestricted")


class AccessRefused(ValueError):
    """A restriction that cannot be set, or work that would carry a restricted dataset's data elsewhere."""


# --- the stored policies ----------------------------------------------------------------------

_cache: tuple[tuple[str, int, int, int], dict[str, DatasetAccess]] | None = None
_cache_lock = threading.Lock()
_write_count = 0


def _path() -> Path:
    # Beside the records, which tests and instances move together.
    from open_geo_service.ingestions import services

    return Path(services.ARTIFACTS_DIR) / ACCESS_FILE


def restricted_datasets() -> dict[str, DatasetAccess]:
    """Every restricted dataset's policy, by dataset id; read again only when the file changes.

    Checked on every chunk request, so the file is read once per change, not once per read.
    """
    global _cache
    path = _path()
    try:
        stat = path.stat()
    except FileNotFoundError:
        return {}
    key = (str(path), stat.st_mtime_ns, stat.st_size, _write_count)
    with _cache_lock:
        if _cache is not None and _cache[0] == key:
            return _cache[1]
    raw = json.loads(path.read_text(encoding="utf-8") or "{}")
    policies = {dataset_id: DatasetAccess.model_validate(item) for dataset_id, item in raw.items()}
    with _cache_lock:
        _cache = (key, policies)
    return policies


def policy(dataset_id: str) -> DatasetAccess:
    """The dataset's policy: its stored restriction, or unrestricted."""
    return restricted_datasets().get(dataset_id, UNRESTRICTED)


def set_policy(dataset_id: str, access: DatasetAccess) -> DatasetAccess:
    """Store the dataset's policy and rewrite the catalog, which marks a restricted dataset as needing sign-in.

    Raises AccessRefused when restricting a dataset while authentication is off: every caller then
    runs with the operator tier, so the restriction would admit everyone. Raises
    `bucket_policy.PublicReadsNotClosed`, with the policy stored, when the bucket may still let
    anyone read the dataset.
    """
    global _write_count
    if access.mode == "restricted" and not authentication_on():
        raise AccessRefused(
            "A dataset can be restricted only while authentication is on; configure a token or an "
            "OIDC provider first (docs/instance_guide.md, Authentication)."
        )
    path = _path()
    with index_lock(path):
        try:
            current = json.loads(path.read_text(encoding="utf-8") or "{}")
        except FileNotFoundError:
            current = {}
        if access.mode == "restricted":
            current[dataset_id] = access.model_dump()
        else:
            current.pop(dataset_id, None)
        storage.write_state(path, json.dumps(current, indent=2, sort_keys=True).encode())
        _write_count += 1
    from open_geo_service.ingestions import services
    from open_geo_service.stac import catalog_files

    services.rewrite_catalog()
    catalog_files.require_public_reads_closed()
    return policy(dataset_id)


def refuse_restrictions_without_authentication() -> None:
    """Refuse to start an instance that has restricted datasets but no authentication.

    With authentication off every caller runs with the operator tier, which reads every dataset,
    so a restriction set earlier would quietly stop holding.
    """
    restricted = sorted(restricted_datasets())
    if restricted and not authentication_on():
        raise RuntimeError(
            f"Datasets {', '.join(restricted)} are restricted, but authentication is off, which would "
            "let anyone read them. Configure a token or an OIDC provider (docs/instance_guide.md, "
            f"Authentication), or lift the restrictions by removing them from {_path()}."
        )


# --- who is reading -------------------------------------------------------------------------

_UNSET = object()
_reader: ContextVar[object] = ContextVar("dataset_reader", default=_UNSET)


@contextmanager
def reading_as(principal: Principal | None) -> Generator[None]:
    """Check every dataset read in the block against *principal*; None reads as the instance itself."""
    token = _reader.set(principal)
    try:
        yield
    finally:
        _reader.reset(token)


def current_reader() -> Principal | None:
    """Who the reads of the work being done are for; None for the instance's own work, which reads everything.

    Set by `reading_as`; otherwise the caller of the request being handled; otherwise None, as for
    the scheduler, the pipeline runner and the catalog writer, which run outside any request.
    """
    reader = _reader.get()
    if reader is not _UNSET:
        return cast("Principal | None", reader)  # set only by reading_as
    from open_geo_service.auth.middleware import request_principal

    return request_principal()


def may_read(dataset_id: str, principal: Principal | None) -> bool:
    """Whether *principal* may read the dataset; None, the instance's own work, reads everything."""
    restriction = restricted_datasets().get(dataset_id)
    if restriction is None or principal is None or principal.tier is Tier.OPERATOR:
        return True
    return principal.id in restriction.readers


def readable(dataset_id: str) -> bool:
    """Whether the current reader may read the dataset."""
    return may_read(dataset_id, current_reader())


def readable_records(records: Iterable[ArtifactRecord]) -> list[ArtifactRecord]:
    """The records of datasets the current reader may read; the read check refuses the others first."""
    return [record for record in records if readable(managed_dataset_id_for(record))]


def refusal(dataset_id: str, principal: Principal | None) -> int | None:
    """The read check, as a status: None to read, 401 to sign in first, 403 for a caller who is not a reader.

    The one decision every way into a dataset's data asks, so a check endpoint for a proxy or a
    bucket credential issuer (CLIM-2054) can ask it too.
    """
    if may_read(dataset_id, principal):
        return None
    return 401 if principal is not None and principal.id == ANONYMOUS.id else 403


def require_readable(dataset_id: str, principal: Principal | None | object = _UNSET) -> None:
    """Raise 401 or 403 unless *principal*, by default the current reader, may read the dataset."""
    reader = current_reader() if principal is _UNSET else cast("Principal | None", principal)
    status = refusal(dataset_id, reader)
    if status == 401:
        raise HTTPException(401, f"Dataset '{dataset_id}' is restricted; sign in", {"WWW-Authenticate": "Bearer"})
    if status == 403:
        raise HTTPException(403, f"Dataset '{dataset_id}' is restricted to its readers")


def readable_path_dataset(request: Request) -> None:
    """A router dependency: refuse a path naming a dataset the caller may not read (`dataset_id`, `collection_id`)."""
    dataset_id = request.path_params.get("dataset_id") or request.path_params.get("collection_id")
    if dataset_id:
        require_readable(dataset_id)


# --- data carried into results ---------------------------------------------------------------

_reads: ContextVar[set[str] | None] = ContextVar("dataset_reads", default=None)


@contextmanager
def noting_reads() -> Generator[set[str]]:
    """Collect the datasets the work in the block loads, so what it makes can be held to their policies."""
    noted: set[str] = set()
    token = _reads.set(noted)
    try:
        yield noted
    finally:
        _reads.reset(token)


def load(dataset_id: str) -> None:
    """Refuse a load the current reader may not make, and record the load.

    Called where a process loads a dataset (`load_collection`, `load_features`), before it looks
    the dataset up, and not where records are listed, so a result is held only to what went into it.
    Every load is recorded, restricted or not, since a dataset can be restricted after the result
    is made.
    """
    require_readable(dataset_id)
    noted = _reads.get()
    if noted is not None:
        noted.add(dataset_id)


def _known(inputs: Iterable[str] | None) -> set[str]:
    """*inputs*, or every restricted dataset where they were never recorded.

    Work done before inputs were noted has data of unknown lineage, which may come from any of them.
    """
    return set(restricted_datasets()) if inputs is None else set(inputs)


def require_readable_inputs(inputs: Iterable[str] | None, principal: Principal | None | object = _UNSET) -> None:
    """Raise 401 or 403 unless *principal*, by default the current reader, may read everything *inputs* names.

    None stands for inputs never recorded, and is held to every restricted dataset.
    """
    for dataset_id in sorted(_known(inputs)):
        require_readable(dataset_id, principal)


def readable_inputs(inputs: Iterable[str] | None) -> bool:
    """Whether the current reader may read everything *inputs* names; None as in `require_readable_inputs`."""
    return all(readable(dataset_id) for dataset_id in _known(inputs))


def refuse_carrying(inputs: Iterable[str] | None) -> None:
    """Refuse to carry data made from *inputs* to others while any of them is restricted.

    For whatever leaves the reader's hands: a publication to a dataset, an export, a pipeline's
    delivery or dry run. None, inputs never recorded, is held to every restricted dataset. Raises
    AccessRefused naming the restricted inputs.
    """
    restricted = sorted(_known(inputs) & restricted_datasets().keys())
    if restricted:
        raise AccessRefused(
            f"The data is made from restricted datasets ({', '.join(restricted)}), so it can be "
            "downloaded by their readers but not published to a dataset or delivered elsewhere"
        )


def any_restricted() -> bool:
    """Whether any dataset is restricted, so answers to signed-in callers must stay out of shared caches."""
    return bool(restricted_datasets())
