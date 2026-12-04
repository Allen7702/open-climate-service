"""Write a Portolan catalog as files through portolan-core, the official writer (CLIM-2008).

portolan-core plans the STAC documents, their README.md and AGENTS.md, and the MapLibre styles
a collection's `style` asset names: it adds the structural links, orders the puts so a reader
never meets a link to a missing document, and deletes what it put before that is no longer written.
"""

from __future__ import annotations

import dataclasses
import json
import posixpath
from collections.abc import Iterable, Mapping
from pathlib import PurePosixPath
from typing import Any

from portolan_core import writer

from open_geo_service.storage import headers

DOCUMENT_NAMES = frozenset({"catalog.json", "collection.json", "README.md", "AGENTS.md"})
"""The file names of the documents a catalog is made of; every other file is data."""

STYLES = headers.STYLES_FOLDER
"""The folder of a collection that holds its MapLibre styles, as Portolan places them beside PMTiles."""

Document = Mapping[str, Any] | str


def write(documents: Mapping[str, Document], prior_keys: Iterable[str], sink: writer.Sink) -> None:
    """Make the catalog hold *documents* and none of the other documents and styles in *prior_keys*."""
    json_documents = {key: doc for key, doc in documents.items() if not isinstance(doc, str)}
    markdown = {key: doc for key, doc in documents.items() if isinstance(doc, str)}
    plan = writer.plan_catalog(json_documents, markdown, prior_managed_keys=managed_keys(prior_keys))
    writer.apply_plan(_without_shadowed_children(plan, json_documents), sink)


def _without_shadowed_children(plan: writer.WritePlan, documents: Mapping[str, Any]) -> writer.WritePlan:
    """*plan* without the relative `child` links portolan-core adds beside a document's absolute one.

    While the bucket is open to public reads, a catalog names a restricted collection on
    GeoService, which takes its readers' sign-in (`catalog_files._localizer`). portolan-core keeps
    that link and adds a relative one to every collection in the tree, which, read from the
    bucket, reaches a 403 that no sign-in opens. So the document's own link is the only one.
    """
    absolute = {
        key: [link["href"] for link in doc.get("links", []) if link.get("rel") == "child" and "://" in link["href"]]
        for key, doc in documents.items()
    }
    operations: list[writer.PutOperation | writer.DeleteOperation] = []
    for operation in plan.operations:
        if isinstance(operation, writer.PutOperation) and absolute.get(operation.key):
            document = json.loads(operation.content)
            here = posixpath.dirname(operation.key)

            def shadowed(link: dict[str, Any], hrefs: list[str] = absolute[operation.key], here: str = here) -> bool:
                if link["rel"] != "child" or "://" in link["href"]:
                    return False
                target = posixpath.normpath(posixpath.join(here, link["href"]))
                return any(href.endswith(f"/stac/{target}") for href in hrefs)

            document["links"] = [link for link in document["links"] if not shadowed(link)]
            content = (json.dumps(document, indent=2, ensure_ascii=False) + "\n").encode()
            operation = dataclasses.replace(operation, content=content)
        operations.append(operation)
    return dataclasses.replace(plan, operations=tuple(operations))


def managed_keys(keys: Iterable[str]) -> list[str]:
    """Of *keys*, those the writer manages, so it deletes them once no longer written.

    The documents of the catalog, each sub-catalog and each collection, and each collection's
    MapLibre styles in its `styles/` folder.
    """
    return sorted(key for key in keys if _managed(PurePosixPath(key)))


def _managed(key: PurePosixPath) -> bool:
    if key.name in DOCUMENT_NAMES:
        return len(key.parts) <= 3
    return len(key.parts) == 4 and key.parts[2] == STYLES and key.suffix == ".json"
