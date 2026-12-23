"""
What extraction produces, as JSON-ready Pydantic models.

An `ExtractionResult` is everything the central service needs to save a file's
metadata. Agents will send these over HTTP, so the central side treats them as
untrusted: the schema is strict and `schema_version` lets the format change later
without guessing. The MIME type and other indexed columns are read from the
metadata itself when the result is saved, so there's no separate field that could
disagree with it.
"""
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

SCHEMA_VERSION = 1


class MetadataVariant(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # None for ordinary files; "original" and "rollback" for PDFs in PDF mode.
    variant: Literal["original", "rollback"] | None
    # exiftool's grouped JSON (`-json -a -u -g`), first element.
    metadata: dict[str, Any]


class ExtractionResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = SCHEMA_VERSION
    # Limits match the file_submissions and metadata_records columns.
    file_name: str = Field(min_length=1, max_length=512)
    file_size: int = Field(ge=0, le=2**31 - 1)  # file_submissions.file_size_bytes is INTEGER
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    exiftool_version: str | None = Field(default=None, max_length=20)
    variants: list[MetadataVariant] = Field(min_length=1, max_length=2)
