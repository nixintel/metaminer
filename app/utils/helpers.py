import hashlib

from app.extraction.files import sha256_file  # noqa: F401  (re-exported)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
