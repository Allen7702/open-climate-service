"""Portable on-disk representation for artifact store paths.

Artifact records are persisted to ``{data_dir}/artifacts/records.json``, which lives
inside the very directory the paths point into. Storing absolute paths there pins the
data directory to the machine and mount point that produced it: a directory ingested in
a container at ``/app/data`` is unreadable from the host, from a restored backup, or
from any deployment that mounts it elsewhere.

Records are therefore written relative to the data root and resolved back to absolute
when loaded, so everything downstream of :func:`decode_record_paths` keeps seeing the
absolute paths it always did.
"""

import os
from pathlib import Path, PurePosixPath
from typing import Any

from open_geo_service import config as api_config

_PATH_FIELD = "path"
_PATH_LIST_FIELD = "asset_paths"
_REPLACED_FIELD = "replaced_files"


def to_portable(raw: str) -> str:
    """Return raw relative to the data root when it points inside it.

    An already-relative path, or a store deliberately kept outside the data
    directory, is returned untouched.
    """
    if not raw:
        return raw
    candidate = Path(raw)
    if not candidate.is_absolute():
        return raw
    from open_geo_service import storage

    try:
        return storage.key(candidate)
    except ValueError:
        return raw


def to_absolute(raw: str) -> str:
    """Return raw as an absolute path against the current data root.

    Relative paths are the portable form and are simply rejoined. An absolute path, a store
    outside the data folder, is returned as recorded.
    """
    if not raw:
        return raw
    candidate = Path(raw)
    if candidate.is_absolute():
        return raw
    # Joined as written, not resolved: a folder of `catalog/` may be a link to another disk.
    return os.path.abspath(api_config.get_data_root() / PurePosixPath(raw))


def _map_record_paths(item: dict[str, Any], convert: Any) -> dict[str, Any]:
    """Apply convert to every path-bearing field of a serialized artifact record."""
    value = item.get(_PATH_FIELD)
    if isinstance(value, str):
        item[_PATH_FIELD] = convert(value)
    assets = item.get(_PATH_LIST_FIELD)
    if isinstance(assets, list):
        item[_PATH_LIST_FIELD] = [convert(entry) if isinstance(entry, str) else entry for entry in assets]
    for replaced in item.get(_REPLACED_FIELD) or []:
        if isinstance(replaced, dict) and isinstance(replaced.get(_PATH_FIELD), str):
            replaced[_PATH_FIELD] = convert(replaced[_PATH_FIELD])
    return item


def decode_record_paths(item: dict[str, Any]) -> dict[str, Any]:
    """Resolve a record's stored paths to absolute, in place."""
    return _map_record_paths(item, to_absolute)


def encode_record_paths(item: dict[str, Any]) -> dict[str, Any]:
    """Rewrite a record's paths into their portable form, in place."""
    return _map_record_paths(item, to_portable)
