"""Raw-file stores: local MinIO (default) and Google Cloud Storage (`--gcs`).

Both land the untouched source bytes under the same keys, so a snapshot sits
at `raw/<key>` in MinIO and at `gs://<GCS_BUCKET>/<key>` in the cloud.
Callers build one store with `get_store()` and never name a backend.
"""

from __future__ import annotations

import json
from abc import ABC, abstractmethod

import boto3
from botocore.client import BaseClient

from .config import RAW_BUCKET, SETTINGS


class MissingSettingError(RuntimeError):
    """A setting the chosen backend needs is empty."""

    def __init__(self, name: str, hint: str) -> None:
        super().__init__(f"{name} is not set: {hint}")


class RawStore(ABC):
    """Where ingestion lands the raw source files."""

    @abstractmethod
    def upload_bytes(self, key: str, data: bytes) -> None:
        """Write `data` to `key`. Overwriting is intentional: reruns stay idempotent."""

    @abstractmethod
    def read_bytes(self, key: str) -> bytes:
        """Content of `key`."""

    @abstractmethod
    def keys(self, prefix: str) -> set[str]:
        """All object keys under `prefix`."""

    @abstractmethod
    def uri(self, key: str) -> str:
        """Address of `key` for logs, e.g. s3://raw/... or gs://bucket/..."""


def google_client_args() -> dict:
    """Credentials for the Google clients.

    GCP_KEY_JSON (Kestra) wins; otherwise the clients read the key file named
    by GOOGLE_APPLICATION_CREDENTIALS (host runs) and take the project from it.
    """
    if not SETTINGS.gcp_key_json:
        return {}
    from google.oauth2 import service_account

    info = json.loads(SETTINGS.gcp_key_json)
    return {
        "credentials": service_account.Credentials.from_service_account_info(info),
        "project": info["project_id"],
    }


def get_client() -> BaseClient:
    return boto3.client(
        "s3",
        endpoint_url=SETTINGS.minio_endpoint,
        aws_access_key_id=SETTINGS.minio_admin,
        aws_secret_access_key=SETTINGS.minio_secret,
    )


def ensure_bucket(client: BaseClient, bucket: str = RAW_BUCKET) -> None:
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        try:
            client.create_bucket(Bucket=bucket)
        except client.exceptions.BucketAlreadyOwnedByYou:
            pass


class MinioStore(RawStore):
    """Local docker object storage. Creates its bucket on first use."""

    def __init__(self, bucket: str = RAW_BUCKET) -> None:
        self.bucket = bucket
        self._client: BaseClient | None = None

    def _connect(self) -> BaseClient:
        # Connect on first use, so a run that touches no file (e.g. an
        # unchanged Epoch CSV) doesn't need MinIO.
        if self._client is None:
            self._client = get_client()
            ensure_bucket(self._client, self.bucket)
        return self._client

    def upload_bytes(self, key: str, data: bytes) -> None:
        self._connect().put_object(Bucket=self.bucket, Key=key, Body=data)

    def read_bytes(self, key: str) -> bytes:
        return self._connect().get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def keys(self, prefix: str) -> set[str]:
        pages = self._connect().get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=prefix
        )
        return {obj["Key"] for page in pages for obj in page.get("Contents", [])}

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"


class GcsStore(RawStore):
    """Cloud Storage bucket provisioned by terraform/.

    Never creates the bucket: Terraform owns it, and the pipeline service
    account has object rights only. Authenticates through
    GOOGLE_APPLICATION_CREDENTIALS (path to the gpu-pipeline JSON key).
    """

    def __init__(self, bucket: str | None = None) -> None:
        # Imported here so local MinIO runs don't load the Google client.
        from google.cloud import storage

        self.bucket = bucket or SETTINGS.gcs_bucket
        if not self.bucket:
            raise MissingSettingError(
                "GCS_BUCKET", "set it to `terraform output -raw bucket_name`"
            )
        self._bucket = storage.Client(**google_client_args()).bucket(self.bucket)

    def upload_bytes(self, key: str, data: bytes) -> None:
        self._bucket.blob(key).upload_from_string(data)

    def read_bytes(self, key: str) -> bytes:
        return self._bucket.blob(key).download_as_bytes()

    def keys(self, prefix: str) -> set[str]:
        return {blob.name for blob in self._bucket.list_blobs(prefix=prefix)}

    def uri(self, key: str) -> str:
        return f"gs://{self.bucket}/{key}"


def get_store(gcs: bool = False) -> RawStore:
    """MinIO unless `gcs` is set; the local docker stack stays the default."""
    return GcsStore() if gcs else MinioStore()
