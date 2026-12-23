"""File helpers used during extraction: hashing, scratch copies, safe deletes."""
import hashlib
import logging
import shutil
from pathlib import Path

from app.extraction.settings import get_settings

logger = logging.getLogger("metaminer.extraction.files")


def sha256_file(path: str | Path, chunk_size: int = 65536) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(chunk_size):
            h.update(chunk)
    return h.hexdigest()


def make_temp_copy(source: str | Path, suffix: str = "") -> Path:
    """Copy a file to the temp directory and return the temp path."""
    source = Path(source)
    temp_dir = get_settings().TEMP_DIR
    temp_dir.mkdir(parents=True, exist_ok=True)
    dest = temp_dir / f"{source.stem}_{sha256_file(source)[:8]}{suffix}{source.suffix}"
    shutil.copy2(source, dest)
    return dest


def delete_file_safe(path: str | Path):
    try:
        Path(path).unlink(missing_ok=True)
    except Exception as e:
        logger.warning(f"Could not delete temp file {path}: {e}")
