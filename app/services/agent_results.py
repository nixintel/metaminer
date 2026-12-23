"""
Saving what crawl agents send: result batches and retained-file uploads.

The project always comes from the job, never from the agent. Each result gets a
receipt keyed by (job, result_key), so a batch sent twice, or sent again by the
next attempt after a job moved to another agent, is saved once.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import secrets
from pathlib import Path
from urllib.parse import quote

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.crawler.download_manager import _should_skip_crawl_file
from app.extraction.files import delete_file_safe
from app.models.crawl_job import AgentResult, AgentUpload, CrawlJob
from app.models.task import Task
from app.schemas.agent import ResultItem
from app.services.agent_service import AgentError, result_key
from app.services.metadata_service import SourceInfo, ingest_result
from app.services.storage import S3FileStore, _safe_name, get_file_store
from config import settings

logger = logging.getLogger("metaminer.agent_results")

UPLOAD_URL_SECONDS = 900


def staged_path(upload_id: str) -> Path:
    # In TEMP_DIR itself, so the hourly temp cleanup removes uploads no result used.
    return settings.TEMP_DIR / f"agent_upload_{upload_id}"


async def _project_id(db: AsyncSession, job: CrawlJob) -> int:
    project_id = (await db.execute(select(Task.project_id).where(Task.id == job.task_id))).scalar_one()
    if project_id is None:
        raise AgentError("The job's task has no project")
    return project_id


# ── Uploads ───────────────────────────────────────────────────────────────────

async def new_upload(db: AsyncSession, job: CrawlJob, *, sha256: str, file_name: str,
                     size: int) -> tuple[AgentUpload, str, dict]:
    """Record an upload and say where it goes: (upload, url, headers)."""
    if not job.options.get("retain_files"):
        raise AgentError("This crawl doesn't keep files")
    if size > settings.CRAWLER_MAX_FILE_SIZE_MB * 1024 * 1024:
        raise AgentError("Bigger than the largest file a crawl downloads")
    upload = AgentUpload(id=secrets.token_hex(16), job_id=job.id, sha256=sha256,
                         file_name=file_name, size=size, storage=settings.RETAINED_STORAGE)
    store = get_file_store()
    if isinstance(store, S3FileStore):
        project_id = await _project_id(db, job)
        key = f"{store.prefix}{int(project_id)}/{sha256}/{_safe_name(file_name)}"
        upload.ref = f"s3://{store.bucket}/{quote(key)}"
        url = await asyncio.to_thread(
            store.client.generate_presigned_url, "put_object",
            Params={"Bucket": store.bucket, "Key": key, "ContentLength": size},
            ExpiresIn=UPLOAD_URL_SECONDS,
        )
        headers = {"Content-Length": str(size)}
    else:
        url = f"/agent/v1/jobs/{job.id}/uploads/{upload.id}"
        headers = {}
    db.add(upload)
    await db.flush()
    return upload, url, headers


async def receive_upload(upload: AgentUpload, chunks) -> None:
    """Stage a local-storage upload, checking its size and hash. Raises AgentError."""
    if upload.storage != "local" or upload.received:
        raise AgentError("That upload isn't waiting for a file")
    settings.TEMP_DIR.mkdir(parents=True, exist_ok=True)
    dest = staged_path(upload.id)
    digest, count = hashlib.sha256(), 0
    try:
        with open(dest, "wb") as f:
            async for chunk in chunks:
                count += len(chunk)
                if count > upload.size:
                    raise AgentError("More bytes than the upload's size")
                digest.update(chunk)
                f.write(chunk)
        if count != upload.size or digest.hexdigest() != upload.sha256:
            raise AgentError("The file doesn't match the upload's size and hash")
    except BaseException:
        delete_file_safe(dest)
        raise
    upload.received, upload.ref = True, str(dest)


async def _retention(db: AsyncSession, job: CrawlJob, item: ResultItem):
    """(retain_from, retained_ref) for a result's upload, or (None, None)."""
    if not item.upload_id or not job.options.get("retain_files"):
        return None, None
    upload = await db.get(AgentUpload, item.upload_id)
    if upload is None or upload.job_id != job.id or upload.sha256 != item.result.sha256:
        logger.warning("Result names an upload that isn't its own; not retained | job_id=%d", job.id)
        return None, None
    if upload.storage == "local":
        if not upload.received:
            logger.warning("Upload never arrived; not retained | job_id=%d", job.id)
            return None, None
        return upload.ref, None
    store = get_file_store()
    if not isinstance(store, S3FileStore) or not upload.ref.startswith(f"s3://{store.bucket}/"):
        logger.warning("Upload went to storage no longer in use; not retained | job_id=%d", job.id)
        return None, None
    try:
        head = await asyncio.to_thread(store.client.head_object, Bucket=store.bucket,
                                       Key=store._key(upload.ref))
    except Exception as e:  # noqa: BLE001 - a missing object is reported the same way
        logger.warning("Upload not found in the bucket; not retained | job_id=%d | %s", job.id, e)
        return None, None
    if head.get("ContentLength") != upload.size:
        logger.warning("Uploaded object has the wrong size; not retained | job_id=%d", job.id)
        return None, None
    upload.received = True
    return None, upload.ref


# ── Results ───────────────────────────────────────────────────────────────────

async def save_results(db: AsyncSession, job: CrawlJob, items: list[ResultItem]) -> list[dict]:
    """Save a batch for a leased (and locked) job. Returns one receipt per item."""
    from app.services.filter_service import load_active_filters

    project_id = await _project_id(db, job)
    deduplicate = bool(job.options.get("deduplicate", True))
    filters = None
    receipts = []
    for item in items:
        r = item.result
        key = result_key(item.source_url, r.sha256 if r else None)
        seen = (await db.execute(
            select(AgentResult.id).where(AgentResult.job_id == job.id, AgentResult.result_key == key)
        )).first()
        if seen:
            receipts.append({"result_key": key, "outcome": "duplicate"})
            continue

        submission_id, staged = None, None
        if r is None:
            outcome = "error"
            logger.warning("Agent couldn't extract a file | job_id=%d | url=%s | error=%s",
                           job.id, item.source_url, item.error, extra={"task_id": job.task_id})
        else:
            try:
                async with db.begin_nested():
                    if await _should_skip_crawl_file(db, project_id, item.source_url, r.sha256,
                                                     item.etag, item.last_modified, deduplicate):
                        outcome = "skipped"
                    else:
                        if filters is None:
                            filters = await load_active_filters(db, project_id)
                        staged, ref = await _retention(db, job, item)
                        summary = await ingest_result(
                            db, project_id, r,
                            SourceInfo(submission_mode="crawl", source_url=item.source_url,
                                       http_etag=item.etag, http_last_modified=item.last_modified),
                            task_id=job.task_id, retain_from=staged, retained_ref=ref,
                            active_filters=filters,
                        )
                        outcome = "skipped" if summary["skipped_duplicate"] else "processed"
                        submission_id = summary.get("submission_id")
            except Exception as e:  # noqa: BLE001 - one bad result mustn't lose the batch
                logger.error("Saving an agent result failed | job_id=%d | url=%s | error=%s",
                             job.id, item.source_url, e, exc_info=True,
                             extra={"task_id": job.task_id})
                outcome = "error"
            finally:
                if staged:
                    delete_file_safe(staged)

        db.add(AgentResult(job_id=job.id, result_key=key, outcome=outcome,
                           submission_id=submission_id))
        if outcome == "processed":
            job.processed += 1
        elif outcome == "skipped":
            job.skipped += 1
        else:
            job.errors += 1
        receipts.append({"result_key": key, "outcome": outcome})
    await db.flush()
    return receipts
