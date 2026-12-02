"""The Content-Type and Cache-Control of a file in `catalog/`, decided by its key.

`/stac` and `/icechunk` send them, and the S3 backend puts them on every object it writes, so a
client reading the bucket directly gets what GeoService would send. Icechunk writes its own
objects without them; a CDN in front of the bucket gives its write-once folders the immutable rule
by path (docs/instance_guide.md).
"""

from __future__ import annotations

from pathlib import Path, PurePosixPath

PARQUET_MEDIA_TYPE = "application/vnd.apache.parquet"
"""The type IANA registered for Parquet in 2024, and the one Portolan requires.

pystac still ships `application/x-parquet`, an older unregistered spelling.
"""
PMTILES_MEDIA_TYPE = "application/vnd.pmtiles"
STYLE_MEDIA_TYPE = "application/vnd.mapbox.style+json"
MARKDOWN_MEDIA_TYPE = "text/markdown"
"""As a STAC link names it; a response or object adds the charset RFC 7763 requires."""

STYLES_FOLDER = "styles"
"""The folder of a feature collection's MapLibre styles, whose JSON files are styles."""

_MEDIA_TYPES = {
    ".json": "application/json",
    ".md": f"{MARKDOWN_MEDIA_TYPE}; charset=utf-8",
    ".parquet": PARQUET_MEDIA_TYPE,
    ".pmtiles": PMTILES_MEDIA_TYPE,
    ".png": "image/png",
}

# Icechunk names every file in these by its id and never rewrites one, so a client can keep it.
# Anything else, the `repo` file above all, changes when a branch moves (CLIM-1580).
IMMUTABLE_ICECHUNK_FOLDERS = frozenset({"chunks", "manifests", "snapshots", "transactions"})
IMMUTABLE_CACHE = "max-age=31536000, immutable"
REVALIDATE = "no-cache"


def media_type(key: str | Path) -> str:
    """The media type of the file at *key*, by its extension and, for a style, its folder."""
    path = PurePosixPath(key)
    if path.parent.name == STYLES_FOLDER and path.suffix == ".json":
        return STYLE_MEDIA_TYPE
    return _MEDIA_TYPES.get(path.suffix, "application/octet-stream")


def cache_control(key: str | Path) -> str:
    """Immutable for an Icechunk store's write-once files; revalidated for everything else.

    The documents change with every records write and a store's `repo` file with every commit.
    """
    parts = PurePosixPath(key).parts
    for index, part in enumerate(parts[:-1]):
        if part.endswith(".icechunk") and parts[index + 1] in IMMUTABLE_ICECHUNK_FOLDERS:
            return IMMUTABLE_CACHE
    return REVALIDATE


def object_attributes(key: str) -> dict[str, str]:
    """The headers an object at *key* is stored with on object storage."""
    return {"Content-Type": media_type(key), "Cache-Control": cache_control(key)}
