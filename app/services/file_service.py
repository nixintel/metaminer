import logging

# Re-exported: these live in app.extraction so agents can use them too.
from app.extraction.files import delete_file_safe, make_temp_copy  # noqa: F401
from config import settings

logger = logging.getLogger("metaminer.file_service")

# Retained files: see app/services/storage.py.


def cleanup_temp_older_than(hours: int):
    """Remove temp files older than `hours` hours."""
    import time
    cutoff = time.time() - hours * 3600
    for f in settings.TEMP_DIR.iterdir():
        if f.is_file() and f.stat().st_mtime < cutoff:
            delete_file_safe(f)
