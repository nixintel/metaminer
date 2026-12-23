"""
The API crawl agents use, under /agent/v1. See app/services/agent_service.py.

Every route takes an agent token (policy "agent"), except /register, which takes
a single-use enrolment token. User sessions are refused here, and agent tokens on
the user API. Job routes need the job's current lease_id; a stale one gets 409,
and the agent must drop the job.

AgentBodyLimit caps request bodies on these routes before anything reads them.
"""
from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import current_agent, current_enrolment, policy
from app.database import get_db
from app.models.agent import Agent, AgentEnrolment
from app.models.crawl_job import AgentUpload
from app.models.log_entry import LogEntry
from app.schemas.agent import (
    ClaimedJob, ClaimResponse, CompleteRequest, FailRequest, HeartbeatRequest, HeartbeatResponse,
    JobOptions, JobStatusResponse, LeaseRequest, LogsRequest, RegisterRequest, RegisterResponse, ResultsRequest,
    ResultsResponse, UploadUrlRequest, UploadUrlResponse,
)
from app.services import agent_results, agent_service
from app.services.agent_service import AgentError
from config import settings

PREFIX = "/agent/v1"
router = APIRouter(prefix=PREFIX, tags=["agent"])

KIB, MIB = 1024, 1024 * 1024


def _timing() -> dict:
    return {"lease_seconds": settings.AGENT_LEASE_SECONDS,
            "heartbeat_seconds": settings.AGENT_HEARTBEAT_SECONDS}


def _http(e: AgentError) -> HTTPException:
    return HTTPException(status_code=e.status, detail=str(e))


async def _job(db, agent, job_id: int, lease_id: str):
    try:
        return await agent_service.leased_job(db, agent, job_id, lease_id)
    except AgentError as e:
        raise _http(e) from None


@router.post("/register", response_model=RegisterResponse, status_code=201,
             dependencies=[policy("agent:enrolment")])
async def register(body: RegisterRequest, db: AsyncSession = Depends(get_db),
                   enrolment: AgentEnrolment = Depends(current_enrolment)):
    try:
        agent, token = await agent_service.register(db, enrolment, version=body.version,
                                                    capacity=body.capacity)
    except AgentError as e:
        raise _http(e) from None
    return RegisterResponse(agent_id=agent.id, name=agent.name, token=token, **_timing())


@router.post("/jobs/claim", response_model=ClaimResponse, dependencies=[policy("agent")],
             responses={204: {"description": "No job to run"}})
async def claim(db: AsyncSession = Depends(get_db), agent: Agent = Depends(current_agent)):
    if agent.status == "draining":
        return ClaimResponse(action="drain")
    job = await agent_service.claim(db, agent)
    if job is None:
        return Response(status_code=204)
    return ClaimResponse(action="run", job=ClaimedJob(
        job_id=job.id, lease_id=job.lease_id, attempt=job.attempt, url=job.url,
        options=JobOptions(**job.options), settings=agent_service.job_settings(), **_timing(),
    ))


@router.post("/jobs/{job_id}/heartbeat", response_model=HeartbeatResponse,
             dependencies=[policy("agent")])
async def heartbeat(job_id: int, body: HeartbeatRequest, db: AsyncSession = Depends(get_db),
                    agent: Agent = Depends(current_agent)):
    job = await _job(db, agent, job_id, body.lease_id)
    action = await agent_service.heartbeat(db, agent, job, files_seen=body.files_seen,
                                           failure_count=body.failure_count)
    return HeartbeatResponse(action=action, **_timing())


@router.post("/jobs/{job_id}/results", response_model=ResultsResponse,
             dependencies=[policy("agent")])
async def results(job_id: int, body: ResultsRequest, db: AsyncSession = Depends(get_db),
                  agent: Agent = Depends(current_agent)):
    job = await _job(db, agent, job_id, body.lease_id)
    if job.cancel_requested:
        raise HTTPException(status_code=409, detail="The crawl was cancelled; drop the job")
    try:
        receipts = await agent_results.save_results(db, job, body.results)
    except AgentError as e:
        raise _http(e) from None
    await agent_service.refresh_task(db, job.task_id)
    return ResultsResponse(receipts=receipts)


@router.post("/jobs/{job_id}/upload-url", response_model=UploadUrlResponse,
             dependencies=[policy("agent")])
async def upload_url(job_id: int, body: UploadUrlRequest, db: AsyncSession = Depends(get_db),
                     agent: Agent = Depends(current_agent)):
    job = await _job(db, agent, job_id, body.lease_id)
    try:
        upload, url, headers = await agent_results.new_upload(
            db, job, sha256=body.sha256, file_name=body.file_name, size=body.size)
    except AgentError as e:
        raise _http(e) from None
    return UploadUrlResponse(upload_id=upload.id, url=url, headers=headers,
                             expires_seconds=agent_results.UPLOAD_URL_SECONDS)


@router.put("/jobs/{job_id}/uploads/{upload_id}", status_code=204,
            dependencies=[policy("agent")])
async def put_upload(job_id: int, upload_id: str, request: Request,
                     lease_id: str = Query(min_length=1, max_length=64),
                     db: AsyncSession = Depends(get_db), agent: Agent = Depends(current_agent)):
    """Local storage only: the file's bytes, as the request body."""
    job = await _job(db, agent, job_id, lease_id)
    upload = await db.get(AgentUpload, upload_id)
    if upload is None or upload.job_id != job.id:
        raise HTTPException(status_code=404, detail="No such upload for this job")
    try:
        await agent_results.receive_upload(upload, request.stream())
    except AgentError as e:
        raise HTTPException(status_code=422, detail=str(e)) from None
    return Response(status_code=204)


@router.post("/jobs/{job_id}/logs", status_code=204, dependencies=[policy("agent")])
async def logs(job_id: int, body: LogsRequest, db: AsyncSession = Depends(get_db),
               agent: Agent = Depends(current_agent)):
    job = await _job(db, agent, job_id, body.lease_id)
    base = f"agent.{agent.name}"
    db.add_all(LogEntry(level=e.level, message=e.message, task_id=job.task_id,
                        logger_name=(f"{base}.{e.logger}" if e.logger else base)[:255])
               for e in body.entries)
    await db.flush()
    return Response(status_code=204)


@router.post("/jobs/{job_id}/complete", response_model=JobStatusResponse,
             dependencies=[policy("agent")])
async def complete(job_id: int, body: CompleteRequest, db: AsyncSession = Depends(get_db),
                   agent: Agent = Depends(current_agent)):
    job = await _job(db, agent, job_id, body.lease_id)
    await agent_service.complete(db, job, files_seen=body.files_seen,
                                 failure_count=body.failure_count,
                                 failed_urls=[f.model_dump() for f in body.failed_urls])
    return JobStatusResponse(status=job.status)


@router.post("/jobs/{job_id}/fail", response_model=JobStatusResponse,
             dependencies=[policy("agent")])
async def fail(job_id: int, body: FailRequest, db: AsyncSession = Depends(get_db),
               agent: Agent = Depends(current_agent)):
    job = await _job(db, agent, job_id, body.lease_id)
    status = await agent_service.fail(db, job, error=body.error, retryable=body.retryable,
                                      files_seen=body.files_seen, failure_count=body.failure_count,
                                      failed_urls=[f.model_dump() for f in body.failed_urls])
    return JobStatusResponse(status=status)


@router.post("/jobs/{job_id}/release", response_model=JobStatusResponse,
             dependencies=[policy("agent")])
async def release(job_id: int, body: LeaseRequest, db: AsyncSession = Depends(get_db),
                  agent: Agent = Depends(current_agent)):
    """Hand the job back unfinished, e.g. on shutdown. It doesn't use up an attempt."""
    job = await _job(db, agent, job_id, body.lease_id)
    return JobStatusResponse(status=await agent_service.release(db, job))


# ── Request size ──────────────────────────────────────────────────────────────

def body_limit(path: str) -> int | None:
    """The largest body a route under PREFIX takes; None for uploads (checked as they stream)."""
    if "/uploads/" in path:
        return None
    if path.endswith("/results"):
        return 16 * MIB
    if path.endswith("/logs"):
        return 2 * MIB
    return 64 * KIB


class AgentBodyLimit:
    """ASGI middleware: 413 for agent requests over their route's limit, read or announced."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not scope["path"].startswith(PREFIX + "/"):
            return await self.app(scope, receive, send)
        limit = body_limit(scope["path"])
        if limit is None:
            return await self.app(scope, receive, send)
        for name, value in scope.get("headers", ()):
            if name == b"content-length":
                try:
                    too_big = int(value) > limit
                except ValueError:
                    too_big = True
                if too_big:
                    return await _too_large(scope, receive, send)

        received = 0

        async def limited():
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    # An HTTPException passes through FastAPI's body parsing as itself.
                    raise HTTPException(status_code=413, detail="Request body too large")
            return message

        return await self.app(scope, limited, send)


async def _too_large(scope, receive, send):
    await JSONResponse({"detail": "Request body too large"}, status_code=413)(scope, receive, send)
