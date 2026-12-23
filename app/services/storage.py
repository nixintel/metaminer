"""
Where retained files are kept.

`get_file_store()` returns the store chosen by RETAINED_STORAGE:

  - "local": files under RETAINED_FILES_DIR/<project_id>/, for development. A
    file's ref is its absolute path, as `file_submissions.retained_path` has
    always held.
  - "s3": any S3-compatible bucket, for production. A file's ref is
    "s3://<bucket>/<key>".

Refs are what `file_submissions.retained_path` stores. Each store opens or deletes
only its own refs and refuses anything else.
"""
from __future__ import annotations

import shutil
from functools import lru_cache
from pathlib import Path
from typing import BinaryIO, Protocol
from urllib.parse import quote, unquote

from app.extraction.files import sha256_file
from config import settings


class StorageError(RuntimeError):
    pass


class FileStore(Protocol):
    def put(self, source: Path, project_id: int, name: str) -> str:
        """Copy a local file into the store and return its ref."""

    def open(self, ref: str) -> BinaryIO:
        """Open a stored file for reading."""

    def delete(self, ref: str) -> None:
        """Remove a stored file. A missing file is not an error."""


def _safe_name(name: str) -> str:
    # Keep only the final path component; never let a name climb out of its folder.
    name = Path(name.replace("\\", "/")).name
    return name if name not in ("", ".", "..") else "file"


class LocalFileStore:
    def __init__(self, root: Path):
        self.root = Path(root)

    def put(self, source: Path, project_id: int, name: str) -> str:
        dest_dir = self.root / str(int(project_id))
        dest_dir.mkdir(parents=True, exist_ok=True)
        name = _safe_name(name)
        dest = dest_dir / name
        # Avoid overwriting if the same name exists
        if dest.exists():
            dest = dest_dir / f"{Path(name).stem}_{sha256_file(source)[:8]}{Path(name).suffix}"
        shutil.copy2(source, dest)
        return str(dest)

    def _path(self, ref: str) -> Path:
        path = Path(ref).resolve()
        if not path.is_relative_to(self.root.resolve()):
            raise StorageError(f"Not a ref in this store: {ref}")
        return path

    def open(self, ref: str) -> BinaryIO:
        return open(self._path(ref), "rb")

    def delete(self, ref: str) -> None:
        self._path(ref).unlink(missing_ok=True)


class S3FileStore:
    def __init__(self, bucket: str, prefix: str = "", client=None):
        self.bucket = bucket
        self.prefix = prefix
        self._client = client

    @property
    def client(self):
        if self._client is None:
            import boto3  # imported lazily: only S3 deployments need it loaded
            kwargs = {}
            if settings.S3_ENDPOINT_URL:
                kwargs["endpoint_url"] = settings.S3_ENDPOINT_URL
            if settings.S3_REGION:
                kwargs["region_name"] = settings.S3_REGION
            if settings.S3_ACCESS_KEY_ID:
                kwargs["aws_access_key_id"] = settings.S3_ACCESS_KEY_ID
                kwargs["aws_secret_access_key"] = settings.S3_SECRET_ACCESS_KEY
            self._client = boto3.client("s3", **kwargs)
        return self._client

    def put(self, source: Path, project_id: int, name: str) -> str:
        # Keyed by content hash, so the same name never overwrites a different file.
        key = f"{self.prefix}{int(project_id)}/{sha256_file(source)}/{_safe_name(name)}"
        self.client.upload_file(str(source), self.bucket, key)
        return f"s3://{self.bucket}/{quote(key)}"

    def _key(self, ref: str) -> str:
        head = f"s3://{self.bucket}/"
        if not ref.startswith(head):
            raise StorageError(f"Not a ref in this store: {ref}")
        return unquote(ref[len(head):])

    def open(self, ref: str) -> BinaryIO:
        return self.client.get_object(Bucket=self.bucket, Key=self._key(ref))["Body"]

    def delete(self, ref: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=self._key(ref))


def get_file_store() -> FileStore:
    """The store the current settings choose (they can change in the admin panel)."""
    return _store_for(settings.RETAINED_STORAGE, settings.RETAINED_FILES_DIR, settings.S3_BUCKET,
                      settings.S3_PREFIX, settings.S3_ENDPOINT_URL, settings.S3_REGION)


@lru_cache(maxsize=4)
def _store_for(kind, root, bucket, prefix, endpoint_url, region) -> FileStore:
    # The S3 client reads endpoint and region from settings; they're in the cache
    # key so a change builds a new client.
    if kind == "s3":
        return S3FileStore(bucket, prefix)
    return LocalFileStore(root)
