"""Public reads of what is published, granted by the bucket's policy (CLIM-2083).

With `storage.public_reads`, the catalog writer keeps one statement in the bucket policy that lets
anyone read the keys it names, so a client reads a published dataset from the bucket rather than
through GeoService. The statement is named by the prefix, so the bucket's other statements, and
another instance's under another prefix, are kept. obstore has no call for a bucket policy, so this
goes through boto3.
"""

from __future__ import annotations

import functools
import hashlib
import json
import logging
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

import boto3
import botocore.config
import botocore.exceptions

from open_geo_service import writer_lease

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

    from open_geo_service.storage.s3 import S3Settings

logger = logging.getLogger(__name__)

_ERRORS = (botocore.exceptions.BotoCoreError, botocore.exceptions.ClientError)


def statement_id(settings: S3Settings) -> str:
    """The Sid of this instance's statement: one per prefix, as a Sid takes letters and digits only."""
    return "GeoServicePublicReads" + hashlib.sha256(settings.prefix.encode()).hexdigest()[:16]


class PublicReadsNotClosed(RuntimeError):
    """The bucket policy could not be written, and this instance's statement may still open a dataset it should not."""


def allow_public_reads(settings: S3Settings, keys: Iterable[str]) -> bool:
    """Let anyone read exactly *keys*, relative to the data folder; a key ending in `/` stands for all below it.

    No keys removes the statement. A policy that cannot be written, too large for the bucket, say,
    is not left as it was, since it may name a dataset restricted since: the statement is removed,
    so the bucket is read through GeoService until a write succeeds. With no statement to remove,
    the refusal is only logged. Returns whether the bucket lets anyone read *keys*: False after a
    refusal. Raises :class:`PublicReadsNotClosed` when the policy cannot be read, or the statement
    cannot be removed.
    """
    sid = statement_id(settings)
    resources = sorted(
        f"arn:aws:s3:::{settings.bucket}/{settings.under_prefix(key)}{'*' if key.endswith('/') else ''}" for key in keys
    )
    # A write to the bucket like any other, so a writer releasing its lease waits for it.
    with writer_lease.bucket_write():
        try:
            client = _client(settings)  # finds the credentials, which can fail as a read does
            policy = _policy(client, settings.bucket)
        except _ERRORS as exc:
            raise PublicReadsNotClosed(f"Cannot read the policy of bucket {settings.bucket}: {exc}") from exc
        statements = policy.get("Statement", [])
        # A policy may hold one statement as an object rather than a list of one.
        current: list[dict[str, Any]] = [statements] if isinstance(statements, dict) else statements
        others = [statement for statement in current if statement.get("Sid") != sid]
        ours = {"Sid": sid, "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": resources}
        wanted = [*others, ours] if resources else others
        if wanted == current:
            return True
        try:
            _put(client, settings.bucket, policy, wanted)
        except _ERRORS as exc:
            if len(others) == len(current):
                logger.warning("The bucket refused the public reads, so it is read through GeoService: %s", exc)
                return False
            logger.exception("Could not write the public reads to the bucket policy; removing them")
            try:
                _put(client, settings.bucket, policy, others)
            except _ERRORS as removal:
                raise PublicReadsNotClosed(
                    f"Cannot write the policy of bucket {settings.bucket}, nor remove its public reads, which may "
                    f"still name a dataset restricted or unpublished since: {removal}"
                ) from removal
            return False
        return True


def _policy(client: S3Client, bucket: str) -> dict[str, Any]:
    try:
        policy: dict[str, Any] = json.loads(client.get_bucket_policy(Bucket=bucket)["Policy"])
    except botocore.exceptions.ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "NoSuchBucketPolicy":
            return {}
        raise
    return policy


def _put(client: S3Client, bucket: str, policy: dict[str, Any], statements: list[dict[str, Any]]) -> None:
    if statements:
        document = {"Version": "2012-10-17", **policy, "Statement": statements}
        client.put_bucket_policy(Bucket=bucket, Policy=json.dumps(document))
    else:
        client.delete_bucket_policy(Bucket=bucket)


@functools.cache
def _client(settings: S3Settings) -> S3Client:
    """A boto3 client of the bucket, with the timeouts and retries of GeoService's other clients."""
    config = botocore.config.Config(
        connect_timeout=settings.connect_timeout_seconds,
        read_timeout=settings.timeout_seconds,
        retries={"total_max_attempts": settings.retries + 1, "mode": "standard"},
        # An endpoint of our own serves buckets under its path, as RustFS and most servers do.
        s3={"addressing_style": "path" if settings.endpoint else "auto"},
    )
    return boto3.client(
        "s3",
        endpoint_url=settings.endpoint,
        region_name=settings.region,
        aws_access_key_id=settings.access_key_id,
        aws_secret_access_key=settings.secret_access_key,
        config=config,
    )
