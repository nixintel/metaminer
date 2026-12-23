"""
The agent's own settings, from METAMINER_* environment variables.

Only METAMINER_API_URL and a token are required. On first start give
METAMINER_ENROLMENT_TOKEN (from `python -m app.cli agent enrol` on the server):
the agent swaps it for its own token and keeps that in STATE_DIR/token, so the
single-use enrolment token is no longer needed. METAMINER_TOKEN overrides the file.

Crawl settings (delays, proxy, file types...) are not set here: each job carries
the server's current values.
"""
from __future__ import annotations

from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AgentSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="METAMINER_", extra="ignore")

    API_URL: str                                  # e.g. https://metaminer.tailnet.ts.net
    ENROLMENT_TOKEN: str = ""
    TOKEN: str = ""
    STATE_DIR: Path = Path("/data")               # token, spool and downloads
    CAPACITY: int = Field(default=1, ge=1, le=10)  # crawls at once
    SPOOL_MAX_MB: int = Field(default=500, ge=1)   # unsent results kept on disk
    POLL_SECONDS: float = Field(default=10.0, gt=0)  # between claims when there's no work
    SHUTDOWN_GRACE_SECONDS: float = Field(default=120.0, ge=0)
    BATCH_SIZE: int = Field(default=20, ge=1, le=50)
    REQUEST_TIMEOUT_SECONDS: float = Field(default=60.0, gt=0)
    LOG_LEVEL: str = "INFO"

    @field_validator("API_URL")
    @classmethod
    def http_url(cls, v: str) -> str:
        v = v.strip().rstrip("/")
        if not v.startswith(("https://", "http://")):
            raise ValueError("METAMINER_API_URL must start with https:// (or http:// for testing)")
        return v

    @property
    def token_file(self) -> Path:
        return self.STATE_DIR / "token"

    @property
    def spool_dir(self) -> Path:
        return self.STATE_DIR / "spool"

    @property
    def work_dir(self) -> Path:
        return self.STATE_DIR / "work"
