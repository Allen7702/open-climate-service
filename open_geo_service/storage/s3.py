"""The S3 backend: `catalog/` in an S3-compatible bucket, chosen with `storage.backend: s3`.

One settings block builds the three clients that reach the bucket: obstore for the object
interface, Icechunk for raster stores and pyarrow for Parquet reads, each with the same
timeouts and retries, so an unreachable endpoint fails within seconds rather than hanging. Only
`catalog/` is in the bucket; the writer's own state stays in `data_dir` (docs/data_folder_layout.md).
"""

from __future__ import annotations

import email.utils
import functools
import urllib.parse
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import icechunk
import obstore
import obstore.exceptions
import pyarrow.fs
from obstore.store import S3Store
from starlette.datastructures import Headers
from starlette.responses import Response
from starlette.types import Receive, Scope, Send

from open_geo_service import writer_lease
from open_geo_service.storage import headers
from open_geo_service.storage.local import Listed

_KEYS = {
    "backend",
    "bucket",
    "prefix",
    "endpoint",
    "region",
    "access_key_id",
    "secret_access_key",
    "connect_timeout_seconds",
    "timeout_seconds",
    "retries",
    "public_reads",
    "public_url",
}


@dataclass(frozen=True)
class S3Settings:
    """Where the bucket is and how to reach it, from the `storage` block of the instance configuration.

    Without `access_key_id` and `secret_access_key`, each client finds credentials the usual AWS
    way: the `AWS_*` environment variables or the machine's role. With `public_reads`, the writer
    keeps the bucket policy open to reads of what is published (`bucket_policy.py`), and with
    `public_url`, where clients read `catalog/` from, the API points them there.
    """

    bucket: str
    prefix: str = ""
    endpoint: str | None = None
    region: str | None = None
    access_key_id: str | None = None
    secret_access_key: str | None = None
    connect_timeout_seconds: float = 5
    timeout_seconds: float = 30
    retries: int = 3
    public_reads: bool = False
    public_url: str | None = None

    @classmethod
    def from_config(cls, block: Mapping[str, Any]) -> S3Settings:
        unknown = sorted(set(block) - _KEYS)
        if unknown:
            raise ValueError(f"storage in GEOSERVICE_CONFIG has unknown keys for the s3 backend: {', '.join(unknown)}")
        bucket = block.get("bucket")
        if not isinstance(bucket, str) or not bucket:
            raise ValueError("storage.bucket in GEOSERVICE_CONFIG is required for the s3 backend")
        if bool(block.get("access_key_id")) != bool(block.get("secret_access_key")):
            raise ValueError("storage in GEOSERVICE_CONFIG needs both access_key_id and secret_access_key, or neither")
        endpoint = block.get("endpoint") or None
        if endpoint is not None and not str(endpoint).startswith(("http://", "https://")):
            raise ValueError(
                f"storage.endpoint in GEOSERVICE_CONFIG must start with http:// or https://, got '{endpoint}'"
            )
        public_reads = block.get("public_reads", False)
        if not isinstance(public_reads, bool):
            raise ValueError(f"storage.public_reads in GEOSERVICE_CONFIG must be true or false, got '{public_reads}'")
        public_url = block.get("public_url") or None
        if public_url is not None and not str(public_url).startswith(("http://", "https://")):
            raise ValueError(
                f"storage.public_url in GEOSERVICE_CONFIG must start with http:// or https://, got '{public_url}'"
            )
        if public_url is not None and public_reads is not True:
            # Clients sent to the bucket would be refused every read.
            raise ValueError("storage.public_url in GEOSERVICE_CONFIG needs public_reads: true")
        return cls(
            bucket=bucket,
            prefix=str(block.get("prefix") or "").strip("/"),
            endpoint=str(endpoint).rstrip("/") if endpoint else None,
            region=block.get("region") or None,
            access_key_id=block.get("access_key_id") or None,
            secret_access_key=block.get("secret_access_key") or None,
            connect_timeout_seconds=float(block.get("connect_timeout_seconds", cls.connect_timeout_seconds)),
            timeout_seconds=float(block.get("timeout_seconds", cls.timeout_seconds)),
            retries=int(block.get("retries", cls.retries)),
            public_reads=public_reads,
            public_url=str(public_url).rstrip("/") if public_url else None,
        )

    @property
    def allow_http(self) -> bool:
        return self.endpoint is not None and self.endpoint.startswith("http://")

    def under_prefix(self, key: str) -> str:
        """*key* below the configured prefix: where it is in the bucket."""
        return f"{self.prefix}/{key}" if self.prefix else key


class S3Objects:
    """The object interface on S3: keys relative to the data folder, `catalog/...`, under the bucket's prefix.

    *root* is the data folder, so a key maps to the same path as on the local disk
    (`storage.locate`). A put replaces the object whole; with `create=True` it fails with
    `FileExistsError` when the key exists, decided by the bucket's conditional write. Writes need
    the writer lease, as every write to the data folder does.
    """

    def __init__(self, root: Path, settings: S3Settings) -> None:
        self.root = root
        self.settings = settings
        self.store = _s3_store(settings)

    def path(self, key: str) -> Path:
        """The path *key* is addressed by, as on the local disk; there is no local file behind it."""
        return self.root / key

    def put(self, key: str, data: bytes, *, create: bool = False) -> None:
        """Write *data* at *key*."""
        try:
            attributes = headers.object_attributes(key)
            with writer_lease.bucket_write():
                obstore.put(self.store, key, data, attributes=attributes, mode="create" if create else "overwrite")
        except obstore.exceptions.AlreadyExistsError as exc:
            raise FileExistsError(key) from exc

    def put_file(self, key: str, source: Path) -> None:
        """Upload *source*, a file written in the staging folder, to *key*, then remove it.

        A large file goes up in parts, and the object appears only once the last part is in, so
        a reader never sees part of it.
        """
        with writer_lease.bucket_write():
            obstore.put(self.store, key, source, attributes=headers.object_attributes(key))
        source.unlink(missing_ok=True)

    def stat(self, key: str) -> Listed | None:
        """The object at *key*, or None when there is none."""
        try:
            meta = obstore.head(self.store, key)
        except FileNotFoundError:
            return None
        return Listed(key, int(meta["size"]), meta["last_modified"])

    def get(self, key: str) -> bytes:
        """The bytes at *key*; `FileNotFoundError` when there are none."""
        return bytes(obstore.get(self.store, key).bytes())

    def delete(self, key: str) -> None:
        """Remove *key*; nothing happens when it is already gone. A failure is an `OSError`, as on a file."""
        try:
            with writer_lease.bucket_write():
                obstore.delete(self.store, key)
        except obstore.exceptions.BaseError as exc:
            raise OSError(f"could not remove '{key}': {exc}") from exc

    def scan(self, prefix: str) -> Iterator[Listed]:
        """Every object under *prefix*, at any depth."""
        for batch in obstore.list(self.store, prefix=prefix):
            for meta in batch:
                yield Listed(meta["path"], int(meta["size"]), meta["last_modified"])

    def level(self, prefix: str) -> tuple[list[str], list[str]]:
        """The keys directly under *prefix*, and the prefixes of its sub-folders, without going deeper."""
        listed = obstore.list_with_delimiter(self.store, prefix=prefix)
        return [meta["path"] for meta in listed["objects"]], list(listed["common_prefixes"])

    def response(
        self, key: str, *, media_type: str, filename: str | None = None, headers: dict[str, str] | None = None
    ) -> Response:
        """A response serving the object at *key*, answering a range request as a file response does."""
        return _ObjectResponse(self.store, key, media_type=media_type, filename=filename, headers=headers)


def icechunk_storage(settings: S3Settings, key: str) -> icechunk.Storage:
    """The Icechunk storage of the repository at *key*, relative to the data folder."""
    return icechunk.s3_storage(
        bucket=settings.bucket,
        prefix=settings.under_prefix(key),
        region=settings.region,
        endpoint_url=settings.endpoint,
        allow_http=settings.allow_http,
        access_key_id=settings.access_key_id,
        secret_access_key=settings.secret_access_key,
        from_env=settings.access_key_id is None,
        # An endpoint of our own serves buckets under its path, as RustFS and most servers do.
        force_path_style=settings.endpoint is not None,
        network_stream_timeout_seconds=int(settings.timeout_seconds),
    )


def icechunk_settings(settings: S3Settings) -> icechunk.StorageSettings:
    """The timeouts and retries Icechunk uses on the bucket, the same as the other clients'."""
    return icechunk.StorageSettings(
        retries=icechunk.StorageRetriesSettings(
            max_tries=settings.retries + 1, initial_backoff_ms=100, max_backoff_ms=2000
        ),
        timeouts=icechunk.StorageTimeoutSettings(
            connect_timeout_ms=int(settings.connect_timeout_seconds * 1000),
            read_timeout_ms=int(settings.timeout_seconds * 1000),
        ),
    )


@functools.cache
def parquet_filesystem(settings: S3Settings) -> pyarrow.fs.FileSystem:
    """The bucket's prefix as a filesystem Parquet files are read from by their keys.

    Through obstore, with the same client options as the object interface: pyarrow's own S3
    client ignores its request timeout on Linux, so a stalled endpoint could hang a read.
    """
    from obstore.fsspec import FsspecStore

    config, client_options, retry_config = _client(settings)
    files = FsspecStore("s3", config=config, client_options=client_options, retry_config=retry_config)  # type: ignore[call-overload]
    root = f"{settings.bucket}/{settings.prefix}" if settings.prefix else settings.bucket
    return pyarrow.fs.SubTreeFileSystem(root, pyarrow.fs.PyFileSystem(pyarrow.fs.FSSpecHandler(files)))


def _client(settings: S3Settings) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """The S3 configuration, client options and retries every obstore client of the bucket is built with."""
    # Only what is set: obstore falls back to the AWS environment for the rest.
    config: dict[str, Any] = {"virtual_hosted_style_request": settings.endpoint is None}
    for name, value in {
        "endpoint": settings.endpoint,
        "region": settings.region,
        "access_key_id": settings.access_key_id,
        "secret_access_key": settings.secret_access_key,
    }.items():
        if value is not None:
            config[name] = value
    client_options = {
        "allow_http": settings.allow_http,
        "connect_timeout": f"{settings.connect_timeout_seconds}s",
        "timeout": f"{settings.timeout_seconds}s",
    }
    retry_config = {
        "max_retries": settings.retries,
        "backoff": {"init_backoff": timedelta(milliseconds=100), "max_backoff": timedelta(seconds=2), "base": 2},
        "retry_timeout": timedelta(seconds=settings.timeout_seconds),
    }
    return config, client_options, retry_config


def store(settings: S3Settings) -> S3Store:
    """The obstore client of the bucket prefix *settings* name."""
    return _s3_store(settings)


@functools.cache
def _s3_store(settings: S3Settings) -> S3Store:
    """The obstore client of the bucket prefix, one per settings, so a read does not build it again."""
    config, client_options, retry_config = _client(settings)
    return S3Store(
        settings.bucket,
        prefix=settings.prefix or None,
        config=config,  # type: ignore[arg-type]
        client_options=client_options,  # type: ignore[arg-type]
        retry_config=retry_config,  # type: ignore[arg-type]
    )


class _ObjectResponse(Response):
    """An object streamed from the bucket, with `Range` answered as `FileResponse` answers it for a file."""

    def __init__(
        self,
        store: S3Store,
        key: str,
        *,
        media_type: str,
        filename: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(content=None, media_type=media_type, headers=headers)
        self._store = store
        self._key = key
        if filename is not None:
            quoted = urllib.parse.quote(filename)
            disposition = (
                f'attachment; filename="{filename}"' if quoted == filename else f"attachment; filename*=utf-8''{quoted}"
            )
            self.headers.setdefault("content-disposition", disposition)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        request = Headers(scope=scope)
        if scope.get("method") == "HEAD":
            try:
                meta = await obstore.head_async(self._store, self._key)
            except FileNotFoundError:
                await Response(status_code=404)(scope, receive, send)
                return
            self._describe(meta, 0, int(meta["size"]), ranged=False)
            await send({"type": "http.response.start", "status": self.status_code, "headers": self.raw_headers})
            await send({"type": "http.response.body", "body": b""})
            return
        # One GET, so the headers describe the bytes sent: the object may be replaced meanwhile
        # (Icechunk's `repo`, a `collection.json`), and a HEAD first could describe another version.
        wanted = _range_option(request.get("range"))
        options: dict[str, Any] = {} if wanted is None else {"range": wanted}
        if wanted is not None and request.get("if-range"):
            options |= _if_range_condition(request["if-range"])
        try:
            result = await obstore.get_async(self._store, self._key, options=options)  # type: ignore[arg-type]
        except FileNotFoundError:
            await Response(status_code=404)(scope, receive, send)
            return
        except obstore.exceptions.PreconditionError:
            # If-Range names another version: the whole object, as RFC 9110 asks.
            wanted = None
            result = await obstore.get_async(self._store, self._key)
        except obstore.exceptions.BaseError as exc:
            # obstore reports the bucket's 416 as a generic error; a timeout or a 503 is not one.
            if wanted is None or "416" not in str(exc):
                raise
            size = (await obstore.head_async(self._store, self._key))["size"]
            await Response(status_code=416, headers={"content-range": f"bytes */{size}"})(scope, receive, send)
            return
        start, end = result.range
        self._describe(result.meta, start, end, ranged=wanted is not None)
        await send({"type": "http.response.start", "status": self.status_code, "headers": self.raw_headers})
        async for chunk in result.stream():
            await send({"type": "http.response.body", "body": bytes(chunk), "more_body": True})
        await send({"type": "http.response.body", "body": b""})

    def _describe(self, meta: Any, start: int, end: int, *, ranged: bool) -> None:
        size = int(meta["size"])
        self.headers["accept-ranges"] = "bytes"
        self.headers["last-modified"] = email.utils.format_datetime(meta["last_modified"], usegmt=True)
        if meta.get("e_tag"):
            self.headers["etag"] = str(meta["e_tag"])
        if ranged:
            self.status_code = 206
            self.headers["content-range"] = f"bytes {start}-{end - 1}/{size}"
        self.headers["content-length"] = str(end - start)


def _range_option(header: str | None) -> Any:
    """The one byte range *header* asks for, as obstore takes it; None for the whole object.

    One range per request, which is what Zarr, Icechunk, PMTiles and Parquet readers send; a
    request for several ranges, or one that cannot be read, gets the whole object, which a
    server may always answer with.
    """
    if not header or not header.startswith("bytes=") or "," in header:
        return None
    first, _, last = header.removeprefix("bytes=").strip().partition("-")
    if not (first.isdigit() or last.isdigit()) or any(part and not part.isdigit() for part in (first, last)):
        return None  # a sign, a second dash or anything else but digits
    try:
        numbers = [int(part) for part in (first, last) if part]
    except ValueError:
        return None  # digits int() does not read, such as superscripts
    if any(number >= _LARGEST_OFFSET for number in numbers):
        return None
    if not first:
        return {"suffix": int(last)}
    if not last:
        return {"offset": int(first)}
    if int(last) < int(first):
        return None
    return (int(first), int(last) + 1)


_LARGEST_OFFSET = 2**63 - 1
"""Larger offsets than obstore's unsigned 64-bit range can hold, with the exclusive end, are no range."""


def _if_range_condition(validator: str) -> dict[str, Any]:
    """The GET condition that keeps a range only while the object is the version *validator* names."""
    if validator.startswith(('"', 'W/"')):
        return {"if_match": validator}
    try:
        return {"if_unmodified_since": email.utils.parsedate_to_datetime(validator)}
    except (TypeError, ValueError):
        return {"if_match": "*-never-matches-*"}  # unreadable: serve the whole object
