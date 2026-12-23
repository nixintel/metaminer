"""Request and response bodies for /agent/v1. Agent data is untrusted: every field is capped."""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.extraction import ExtractionResult

MAX_RESULTS_PER_BATCH = 50
MAX_LOGS_PER_BATCH = 500
MAX_FAILED_URLS = 200


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class RegisterRequest(_Strict):
    version: str | None = Field(default=None, max_length=64)
    capacity: int = Field(default=1, ge=1, le=10)


class RegisterResponse(BaseModel):
    agent_id: int
    name: str
    token: str
    lease_seconds: int
    heartbeat_seconds: int


class FailedUrl(_Strict):
    url: str = Field(max_length=4096)
    error: str = Field(default="", max_length=2000)


class LeaseRequest(_Strict):
    lease_id: str = Field(min_length=1, max_length=64)


class HeartbeatRequest(LeaseRequest):
    files_seen: int | None = Field(default=None, ge=0, le=10_000_000)
    failure_count: int | None = Field(default=None, ge=0, le=10_000_000)


class HeartbeatResponse(BaseModel):
    action: Literal["continue", "cancel", "drain"]
    lease_seconds: int
    heartbeat_seconds: int


class JobOptions(BaseModel):
    depth_limit: int | None = None
    allowed_file_types: list[str] | None = None
    full_download: bool = False
    retain_files: bool = False
    deduplicate: bool = True
    robotstxt_obey: bool | None = None
    crawl_images: bool | None = None
    allow_cross_domain: bool | None = None


class ClaimedJob(BaseModel):
    job_id: int
    lease_id: str
    attempt: int
    url: str
    options: JobOptions
    settings: dict
    lease_seconds: int
    heartbeat_seconds: int


class ClaimResponse(BaseModel):
    action: Literal["run", "drain"]
    job: ClaimedJob | None = None


class ResultItem(_Strict):
    source_url: str = Field(min_length=1, max_length=4096)
    etag: str | None = Field(default=None, max_length=512)
    last_modified: str | None = Field(default=None, max_length=128)
    result: ExtractionResult | None = None
    error: str | None = Field(default=None, max_length=2000)  # the agent couldn't extract it
    upload_id: str | None = Field(default=None, max_length=32)

    @model_validator(mode="after")
    def one_of_result_or_error(self):
        if (self.result is None) == (self.error is None):
            raise ValueError("give either result or error")
        if self.upload_id and self.result is None:
            raise ValueError("upload_id needs a result")
        return self


class ResultsRequest(LeaseRequest):
    results: list[ResultItem] = Field(min_length=1, max_length=MAX_RESULTS_PER_BATCH)


class Receipt(BaseModel):
    result_key: str
    outcome: Literal["processed", "skipped", "error", "duplicate"]


class ResultsResponse(BaseModel):
    receipts: list[Receipt]


class UploadUrlRequest(LeaseRequest):
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    file_name: str = Field(min_length=1, max_length=512)
    size: int = Field(ge=0, le=2**31 - 1)


class UploadUrlResponse(BaseModel):
    upload_id: str
    method: Literal["PUT"] = "PUT"
    url: str                      # absolute (S3) or a path on this API (local storage)
    headers: dict[str, str] = {}
    expires_seconds: int


class LogItem(_Strict):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"]
    message: str = Field(max_length=8000)
    logger: str | None = Field(default=None, max_length=128)


class LogsRequest(LeaseRequest):
    entries: list[LogItem] = Field(min_length=1, max_length=MAX_LOGS_PER_BATCH)


class CompleteRequest(LeaseRequest):
    files_seen: int = Field(default=0, ge=0, le=10_000_000)
    failure_count: int = Field(default=0, ge=0, le=10_000_000)
    failed_urls: list[FailedUrl] = Field(default=[], max_length=MAX_FAILED_URLS)


class FailRequest(CompleteRequest):
    error: str = Field(min_length=1, max_length=4000)
    retryable: bool = True


class JobStatusResponse(BaseModel):
    status: str
