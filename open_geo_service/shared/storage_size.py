"""Measure how much disk a stored artifact takes.

Measured once, when an ingest, sync, openEO publish or feature refresh has finished writing, and
recorded on the artifact as `size_bytes`. Never measured on a page load: a store can be hundreds
of thousands of chunk files, and walking them while a heavy job holds the GIL took the overview
page from seconds to many minutes.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING

from open_geo_service import storage

if TYPE_CHECKING:
    from open_geo_service.ingestions.schemas import ArtifactRecord

logger = logging.getLogger(__name__)


def stored_bytes(path: str | Path) -> int:
    """Bytes the artifact at *path* stores.

    For an Icechunk repository, the bytes of the chunks its branches and tags reach, as Icechunk
    reports them: the versions it keeps, without data awaiting collection or its small metadata
    files. For anything else, or when Icechunk cannot tell, the bytes of the files under *path*,
    or of the file at it.

    A path that is missing or unreadable counts as 0 rather than raising, since a size is a
    figure for display and an ingest must not fail over it.
    """
    root = Path(path)
    try:
        if storage.repository_exists(root):
            return int(storage.open_repository(root).chunk_storage_stats().non_virtual_bytes())
    except Exception:
        logger.warning("Could not read the size of '%s' from Icechunk; measuring its files", root, exc_info=True)
    try:
        return storage.size(root) or sum(listed.size for listed in storage.scan(root))
    except (OSError, ValueError):
        return 0


def newest_per_store(records: Iterable[ArtifactRecord]) -> list[ArtifactRecord]:
    """The newest record for each store path, which carries that store's current size.

    Successive ingests and syncs of a dataset append to one store, each leaving a record with
    the size it left behind, so only the newest counts. A record without a path stores nothing.
    """
    newest: dict[str, ArtifactRecord] = {}
    for record in records:
        if record.path and (record.path not in newest or record.created_at > newest[record.path].created_at):
            newest[record.path] = record
    return list(newest.values())
