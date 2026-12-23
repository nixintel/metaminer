import shutil
import logging
from pathlib import Path

# Re-exported: these live in app.extraction so agents can use them too.
from app.extraction.files import delete_file_safe, make_temp_copy, sha256_file  # noqa: F401
from config import settings

logger = logging.getLogger("metaminer.file_service")


def retain_file(source: str | Path, project_id: int, original_name: str) -> Path:
    """Copy a file to the retained files directory and return the path."""
    dest_dir = settings.RETAINED_FILES_DIR / str(project_id)
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / original_name
    # Avoid overwriting if the same name exists
    if dest.exists():
        stem = Path(original_name).stem
        ext = Path(original_name).suffix
        dest = dest_dir / f"{stem}_{sha256_file(source)[:8]}{ext}"
    shutil.copy2(source, dest)
    return dest


def cleanup_temp_older_than(hours: int):
    """Remove temp files older than `hours` hours."""
    import time
    cutoff = time.time() - hours * 3600
    for f in settings.TEMP_DIR.iterdir():
        if f.is_file() and f.stat().st_mtime < cutoff:
            delete_file_safe(f)
