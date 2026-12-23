"""
Settings the extraction code needs, and nothing else.

`config.Settings` inherits these fields, and `config.py` registers its own settings
object with `use_settings()`, so the API and workers have one settings object. An
agent has no `config` module: it gets a plain `ExtractionSettings` built from the
same environment variables.
"""
from pathlib import Path

from pydantic_settings import BaseSettings


class ExtractionSettings(BaseSettings):
    # --- PDF Mode ---
    PDF_MODE_ENABLED: bool = True

    # --- exiftool ---
    EXIFTOOL_PATH: str = "exiftool"
    EXIFTOOL_TIMEOUT_SECONDS: int = 30

    # --- Scratch space (PDF rollback works on a copy here) ---
    TEMP_DIR: Path = Path("/app/data/temp")

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8", "extra": "ignore"}


_active: ExtractionSettings | None = None


def get_settings() -> ExtractionSettings:
    """The settings in use: the registered object, or one built from the environment."""
    global _active
    if _active is None:
        _active = ExtractionSettings()
    return _active


def use_settings(settings: ExtractionSettings) -> None:
    """Make extraction read `settings` (config.py passes the app-wide object)."""
    global _active
    _active = settings
