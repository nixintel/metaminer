"""
Saving extracted metadata.

Extraction (app.extraction.extract_file) reads a file and needs no database.
ingest_result() takes its ExtractionResult and does the rest: dedup within the
project, retention, the submission and its records, and auto-tagging filters.
process_single_file() runs both for a file on this machine.
"""
import asyncio
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.extraction import ExtractionResult, extract_file
from app.extraction.files import sha256_file
from app.models.file_submission import FileSubmission
from app.models.metadata_record import MetadataRecord
from app.models.metadata_filter_match import MetadataFilterMatch
from app.services.storage import get_file_store

logger = logging.getLogger("metaminer.metadata_service")

# Fields promoted to metadata_records columns for SQL filtering
PROMOTED_FIELDS = {
    "FileName": "file_name",
    "FileType": "file_type",
    "FileTypeExtension": "file_type_extension",
    "MIMEType": "mime_type",
    "FileSize": "file_size",
    "CreateDate": "create_date",
    "ModifyDate": "modify_date",
    "Author": "author",
    "Title": "title",
    "CreatorTool": "creator_tool",
    "Producer": "producer",
    "PDFVersion": "pdf_version",
}


def _extract_promoted(meta: dict) -> dict:
    """Flatten grouped exiftool JSON and extract promoted fields."""
    flat = {}
    for section in meta.values() if isinstance(meta, dict) else [meta]:
        if isinstance(section, dict):
            flat.update(section)

    result = {}
    for exif_key, col_name in PROMOTED_FIELDS.items():
        val = flat.get(exif_key)
        result[col_name] = str(val) if val is not None else None
    return result


def _make_record(submission_id: int, meta: dict, pdf_variant: str | None, version: str | None) -> MetadataRecord:
    promoted = _extract_promoted(meta)
    return MetadataRecord(
        submission_id=submission_id,
        pdf_variant=pdf_variant,
        raw_json=json.dumps(meta),
        exiftool_version=version,
        **promoted,
    )


def _apply_filters(rec: MetadataRecord, meta: dict, source_url: str | None, active_filters) -> None:
    """Auto-tag a freshly built record, recording EVERY matching single filter.

    Records a metadata_filter_matches row per match (via the cascade relationship, so they
    flush with the record). Sets interesting=True if any matched; sets interesting_reason
    (the first match's descriptor) only when not already set — preserving a "manual" mark.
    """
    if not active_filters:
        return
    matched_ids, first_reason = active_filters.evaluate_all(source_url, rec.raw_json, meta)
    if not matched_ids:
        return
    for fid in matched_ids:
        rec.filter_matches.append(MetadataFilterMatch(filter_id=fid))
    if not rec.interesting:
        rec.interesting = True
    if rec.interesting_reason is None:
        rec.interesting_reason = first_reason
    logger.info(
        "Auto-tagged interesting | submission_id=%s | variant=%s | matched_filters=%d | reason=%s",
        rec.submission_id, rec.pdf_variant, len(matched_ids), first_reason,
    )


async def _is_duplicate(db: AsyncSession, project_id: int, file_hash: str) -> bool:
    result = await db.execute(
        select(FileSubmission.id)
        .where(FileSubmission.project_id == project_id)
        .where(FileSubmission.file_hash_sha256 == file_hash)
        .limit(1)
    )
    return result.scalar() is not None


@dataclass(frozen=True)
class SourceInfo:
    """Where a file came from. Stored on its submission."""
    submission_mode: str = "manual"   # 'manual' | 'bulk' | 'crawl' | 'telegram'
    source_url: str | None = None
    http_etag: str | None = None
    http_last_modified: str | None = None
    original_path: str | None = None


def _skipped(project_id: int, file_name: str, submission_mode: str) -> dict:
    return {
        "submission_id": None,
        "project_id": project_id,
        "original_filename": file_name,
        "submission_mode": submission_mode,
        "records_created": 0,
        "skipped_duplicate": True,
    }


async def ingest_result(
    db: AsyncSession,
    project_id: int,
    result: ExtractionResult,
    source: SourceInfo = SourceInfo(),
    *,
    task_id: int | None = None,
    retain_from: str | Path | None = None,
    retained_ref: str | None = None,
    active_filters=None,
) -> dict:
    """Save an ExtractionResult to a project, unless the project already has the file.

    retain_from: a local copy of the file to keep in the retained-file store.
    retained_ref: the file's ref, when it is in the store already (an agent's upload).
    active_filters: a preloaded FilterSet; loaded here if not given.
    Flushes but doesn't commit. Returns the same summary as process_single_file.
    """
    if await _is_duplicate(db, project_id, result.sha256):
        logger.info(
            "Skipped (duplicate in project) | file=%s | project_id=%d",
            result.file_name, project_id,
        )
        return _skipped(project_id, result.file_name, source.submission_mode)

    retained_path = retained_ref
    if retain_from is not None:
        retained_path = await asyncio.to_thread(
            get_file_store().put, Path(retain_from), project_id, result.file_name
        )
        logger.info("File retained | file=%s | retained_path=%s", result.file_name, retained_path)

    first = _extract_promoted(result.variants[0].metadata)
    submission = FileSubmission(
        project_id=project_id,
        task_id=task_id,
        original_filename=result.file_name,
        original_path=source.original_path,
        source_url=source.source_url,
        http_etag=source.http_etag,
        http_last_modified=source.http_last_modified,
        file_hash_sha256=result.sha256,
        file_size_bytes=result.file_size,
        mime_type=first.get("mime_type"),
        submission_mode=source.submission_mode,
        retained=retained_path is not None,
        retained_path=retained_path,
    )
    db.add(submission)
    await db.flush()

    logger.info(
        "Submission created | submission_id=%d | file=%s | hash=%s...",
        submission.id, result.file_name, result.sha256[:12],
    )

    # Auto-tagging filters. Callers in hot loops preload these once per task and pass them
    # in; if not provided, load once here (one query for this file) as a safe fallback.
    if active_filters is None:
        from app.services.filter_service import load_active_filters
        active_filters = await load_active_filters(db, project_id)

    for v in result.variants:
        rec = _make_record(submission.id, v.metadata, v.variant, result.exiftool_version)
        _apply_filters(rec, v.metadata, source.source_url, active_filters)
        db.add(rec)
        promoted = _extract_promoted(v.metadata)
        logger.info(
            "Metadata record saved | submission_id=%d | variant=%s | file_type=%s | "
            "mime_type=%s | pdf_version=%s | author=%s | title=%s",
            submission.id, v.variant, promoted.get("file_type"), promoted.get("mime_type"),
            promoted.get("pdf_version"), promoted.get("author"), promoted.get("title"),
        )

    await db.flush()

    logger.info(
        "Complete | submission_id=%d | file=%s | records_created=%d",
        submission.id, result.file_name, len(result.variants),
    )

    return {
        "submission_id": submission.id,
        "project_id": project_id,
        "original_filename": result.file_name,
        "submission_mode": source.submission_mode,
        "records_created": len(result.variants),
        "skipped_duplicate": False,
    }


async def process_single_file(
    db: AsyncSession,
    project_id: int,
    file_path: str,
    retain_file_opt: bool = False,
    pdf_mode: bool | None = None,
    task_id: int | None = None,
    submission_mode: str = "manual",
    source_url: str | None = None,
    http_etag: str | None = None,
    http_last_modified: str | None = None,
    active_filters=None,
) -> dict:
    """Extract a local file and save it: extract_file() then ingest_result().

    A file the project already has is skipped before exiftool runs.
    """
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    file_hash = await asyncio.to_thread(sha256_file, path)
    logger.info(
        "Processing file | file=%s | size=%d bytes | project_id=%d | mode=%s | source_url=%s",
        path.name, path.stat().st_size, project_id, submission_mode, source_url,
    )

    # Cheap early check, so duplicates never reach exiftool. ingest_result checks again.
    if await _is_duplicate(db, project_id, file_hash):
        logger.info(
            "Skipped (duplicate in project) | file=%s | project_id=%d",
            path.name, project_id,
        )
        return _skipped(project_id, path.name, submission_mode)

    result = await asyncio.to_thread(extract_file, path, pdf_mode, file_hash)
    return await ingest_result(
        db,
        project_id,
        result,
        SourceInfo(
            submission_mode=submission_mode,
            source_url=source_url,
            http_etag=http_etag,
            http_last_modified=http_last_modified,
            original_path=str(path),
        ),
        task_id=task_id,
        retain_from=path if retain_file_opt else None,
        active_filters=active_filters,
    )
