"""
Crawl agents: enrolment, tokens, and the jobs they lease.

Tokens
  An admin enrols an agent with `python -m app.cli agent enrol --name X`, which
  prints a single-use enrolment token ("mme_..."). The agent swaps it at
  POST /agent/v1/register for its own token ("mma_..."). Only SHA-256 hashes are
  stored. Agent tokens work only on /agent/v1 and user sessions only on /api/v1:
  each is looked up in its own table.

Jobs and leases
  A crawl run by agents has one crawl_jobs row per start URL. An agent claims a
  queued job and gets a lease (lease_id, expiring after AGENT_LEASE_SECONDS); every
  call about the job must carry the lease and be inside it, or it's refused, so an
  agent that lost its lease can't write. Heartbeats renew it. A lease that runs out
  sends the job back to the queue until it has used max_attempts; then it fails.
  Only one job per host is leased at a time, across all agents.

  Calls about a job lock its row, so they run one at a time and the expiry sweep
  can't take the job away while a batch of results is being saved.

The parent task's status and counters are worked out from its jobs (refresh_task).
"""
from __future__ import annotations

import hashlib
import secrets
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

from sqlalchemy import func, literal, select, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.agent import Agent, AgentEnrolment
from app.models.crawl_job import CrawlJob
from app.models.task import Task
from app.services.auth_service import hash_token
from config import settings

AGENT_TOKEN_PREFIX = "mma_"
ENROLMENT_TOKEN_PREFIX = "mme_"
TERMINAL = ("completed", "failed", "cancelled")
# Panel sections an agent needs for a crawl; sent with each job it claims.
AGENT_SECTIONS = ("Crawler", "Proxy", "Extraction")
_CLAIM_TRIES = 5


class AgentError(Exception):
    status = 400


class LeaseLost(AgentError):
    """The call's lease isn't the job's current, live lease."""
    status = 409


class NameTaken(AgentError):
    status = 409


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ── Enrolment and tokens ──────────────────────────────────────────────────────

def _new_token(prefix: str) -> str:
    return prefix + secrets.token_urlsafe(32)


async def create_enrolment(db: AsyncSession, name: str, labels: list[str] | None = None,
                           hours: int = 24) -> str:
    """A single-use enrolment token for a new agent. Returned once; only its hash is kept."""
    name = name.strip()
    if not name or len(name) > 64:
        raise AgentError("An agent name is 1-64 characters")
    if (await db.execute(select(Agent.id).where(Agent.name == name))).first():
        raise NameTaken(f"An agent named {name!r} exists already")
    token = _new_token(ENROLMENT_TOKEN_PREFIX)
    db.add(AgentEnrolment(name=name, token_hash=hash_token(token),
                          labels=sorted(set(labels or [])),
                          expires_at=_now() + timedelta(hours=hours)))
    await db.flush()
    return token


async def resolve_enrolment(db: AsyncSession, token: str) -> AgentEnrolment | None:
    if not token.startswith(ENROLMENT_TOKEN_PREFIX):
        return None
    row = (await db.execute(
        select(AgentEnrolment).where(AgentEnrolment.token_hash == hash_token(token))
        .with_for_update()
    )).scalar_one_or_none()
    if row is None or row.used_at is not None or row.expires_at <= _now():
        return None
    return row


async def register(db: AsyncSession, enrolment: AgentEnrolment, *, version: str | None,
                   capacity: int) -> tuple[Agent, str]:
    """Use up an enrolment and create its agent. Returns the agent and its token (shown once)."""
    if (await db.execute(select(Agent.id).where(Agent.name == enrolment.name))).first():
        raise NameTaken(f"An agent named {enrolment.name!r} exists already")
    token = _new_token(AGENT_TOKEN_PREFIX)
    agent = Agent(name=enrolment.name, token_hash=hash_token(token), status="active",
                  labels=enrolment.labels, version=version, capacity=capacity,
                  last_seen_at=_now())
    db.add(agent)
    await db.flush()
    enrolment.used_at, enrolment.agent_id = _now(), agent.id
    await db.flush()
    return agent, token


async def resolve_agent(db: AsyncSession, token: str) -> Agent | None:
    """The agent with this token, unless it's revoked."""
    if not token.startswith(AGENT_TOKEN_PREFIX):
        return None
    agent = (await db.execute(
        select(Agent).where(Agent.token_hash == hash_token(token))
    )).scalar_one_or_none()
    if agent is None or agent.status == "revoked":
        return None
    agent.last_seen_at = _now()
    return agent


async def set_status(db: AsyncSession, name: str, status: str) -> Agent:
    """Drain, revoke or reactivate an agent. Revoking hands its jobs back to the queue."""
    agent = (await db.execute(select(Agent).where(Agent.name == name))).scalar_one_or_none()
    if agent is None:
        raise AgentError(f"No agent named {name!r}")
    if agent.status == "revoked" and status != "revoked":
        raise AgentError("A revoked agent can't come back; enrol a new one")
    if status == "revoked":
        jobs = (await db.execute(
            update(CrawlJob)
            .where(CrawlJob.agent_id == agent.id, CrawlJob.status == "leased")
            .values(status="queued", agent_id=None, lease_id=None, lease_expires_at=None)
            .returning(CrawlJob.task_id)
        )).scalars().all()
        agent.revoked_at = _now()
    agent.status = status
    await db.flush()
    for task_id in set(jobs if status == "revoked" else ()):
        await refresh_task(db, task_id)
    return agent


# ── Creating and cancelling jobs ──────────────────────────────────────────────

def host_of(url: str) -> str:
    host = urlsplit(url.strip()).hostname
    if not host:
        raise ValueError(f"URL has no host: {url}")
    return host.rstrip(".").lower()[:255]


def add_jobs(db: AsyncSession, task: Task, urls: list[str], options: dict) -> list[CrawlJob]:
    jobs = [CrawlJob(task_id=task.id, url=u, host=host_of(u), options=dict(options),
                     required_labels=[], status="queued",
                     max_attempts=settings.AGENT_JOB_MAX_ATTEMPTS)
            for u in urls]
    db.add_all(jobs)
    return jobs


async def cancel_jobs(db: AsyncSession, task_id: int) -> None:
    """Queued jobs are cancelled now; leased ones are told at their next heartbeat.

    Results already received are kept. Run this before changing the task row, so
    rows are locked jobs-first, as the agent calls lock them.
    """
    now = _now()
    await db.execute(
        update(CrawlJob).where(CrawlJob.task_id == task_id, CrawlJob.status == "queued")
        .values(status="cancelled", finished_at=now)
    )
    await db.execute(
        update(CrawlJob).where(CrawlJob.task_id == task_id, CrawlJob.status == "leased")
        .values(cancel_requested=True)
    )


# ── Leases ────────────────────────────────────────────────────────────────────

def _release(job: CrawlJob, status: str, error: str | None = None) -> None:
    job.status = status
    job.lease_id = None
    job.lease_expires_at = None
    if status == "queued":
        job.agent_id = None
    else:
        job.finished_at = _now()
    if error is not None:
        job.error = error


async def requeue_expired(db: AsyncSession) -> int:
    """Take back jobs whose lease ran out. Returns how many."""
    now = _now()
    expired = (await db.execute(
        select(CrawlJob).where(CrawlJob.status == "leased", CrawlJob.lease_expires_at <= now)
        .order_by(CrawlJob.id).with_for_update(skip_locked=True)
    )).scalars().all()
    for job in expired:
        if job.cancel_requested:
            _release(job, "cancelled")
        elif job.attempt >= job.max_attempts:
            _release(job, "failed", f"The agent stopped responding; gave up after "
                                    f"{job.attempt} attempt(s)")
        else:
            _release(job, "queued", "The agent stopped responding; queued again")
    await db.flush()
    for task_id in {j.task_id for j in expired}:
        await refresh_task(db, task_id)
    return len(expired)


async def claim(db: AsyncSession, agent: Agent) -> CrawlJob | None:
    """Lease the next job this agent can run, or None."""
    await requeue_expired(db)
    held = (await db.execute(
        select(func.count()).select_from(CrawlJob)
        .where(CrawlJob.agent_id == agent.id, CrawlJob.status == "leased")
    )).scalar_one()
    if held >= agent.capacity:
        return None
    busy_hosts = select(CrawlJob.host).where(CrawlJob.status == "leased")
    for _ in range(_CLAIM_TRIES):
        job = (await db.execute(
            select(CrawlJob)
            .where(CrawlJob.status == "queued",
                   CrawlJob.host.not_in(busy_hosts),
                   CrawlJob.required_labels.contained_by(literal(agent.labels or [], JSONB)))
            .order_by(CrawlJob.id).limit(1)
            .with_for_update(skip_locked=True)
        )).scalar_one_or_none()
        if job is None:
            return None
        now = _now()
        try:
            async with db.begin_nested():
                job.status = "leased"
                job.agent_id = agent.id
                job.lease_id = secrets.token_hex(16)
                job.lease_expires_at = now + timedelta(seconds=settings.AGENT_LEASE_SECONDS)
                job.attempt += 1
                job.cancel_requested = False
                job.started_at = job.started_at or now
                job.error = None
                # A new attempt starts the crawl again; these are its own counts.
                job.files_seen = job.failure_count = 0
                job.failed_urls = []
        except IntegrityError:
            # Another agent leased a job for the same host meanwhile; look again.
            continue
        await refresh_task(db, job.task_id)
        return job
    return None


async def leased_job(db: AsyncSession, agent: Agent, job_id: int, lease_id: str) -> CrawlJob:
    """The job, locked, if this call holds its live lease. Raises LeaseLost otherwise."""
    job = (await db.execute(
        select(CrawlJob).where(CrawlJob.id == job_id).with_for_update()
    )).scalar_one_or_none()
    if job is None or job.agent_id != agent.id:
        raise LeaseLost("This agent holds no lease on that job")
    if (job.status != "leased" or job.lease_id is None
            or not secrets.compare_digest(job.lease_id, lease_id)
            or job.lease_expires_at <= _now()):
        raise LeaseLost("The lease is no longer valid; drop the job")
    return job


def _set_progress(job: CrawlJob, files_seen=None, failure_count=None, failed_urls=None) -> None:
    if files_seen is not None:
        job.files_seen = files_seen
    if failure_count is not None:
        job.failure_count = failure_count
    if failed_urls is not None:
        job.failed_urls = failed_urls


async def heartbeat(db: AsyncSession, agent: Agent, job: CrawlJob, *, files_seen=None,
                    failure_count=None) -> str:
    """Renew the lease. Returns what the agent should do: continue, cancel or drain."""
    _set_progress(job, files_seen, failure_count)
    if job.cancel_requested:
        _release(job, "cancelled")
        action = "cancel"
    else:
        job.lease_expires_at = _now() + timedelta(seconds=settings.AGENT_LEASE_SECONDS)
        action = "drain" if agent.status == "draining" else "continue"
    await db.flush()
    await refresh_task(db, job.task_id)
    return action


async def complete(db: AsyncSession, job: CrawlJob, *, files_seen, failure_count,
                   failed_urls) -> None:
    _set_progress(job, files_seen, failure_count, failed_urls)
    _release(job, "cancelled" if job.cancel_requested else "completed")
    await db.flush()
    await refresh_task(db, job.task_id)


async def fail(db: AsyncSession, job: CrawlJob, *, error: str, retryable: bool,
               files_seen=None, failure_count=None, failed_urls=None) -> str:
    """Record a failed attempt. Returns the job's new status."""
    _set_progress(job, files_seen, failure_count, failed_urls)
    if job.cancel_requested:
        _release(job, "cancelled")
    elif retryable and job.attempt < job.max_attempts:
        _release(job, "queued", error)
    else:
        _release(job, "failed", error)
    await db.flush()
    await refresh_task(db, job.task_id)
    return job.status


async def release(db: AsyncSession, job: CrawlJob) -> str:
    """Hand a job back unfinished (the agent is shutting down). Not counted as an attempt."""
    if job.cancel_requested:
        _release(job, "cancelled")
    else:
        job.attempt = max(job.attempt - 1, 0)
        _release(job, "queued", "Handed back by its agent")
    await db.flush()
    await refresh_task(db, job.task_id)
    return job.status


# ── The parent task ───────────────────────────────────────────────────────────

async def refresh_task(db: AsyncSession, task_id: int) -> Task | None:
    """Work out a task's status and counters from its jobs.

    Locks the task row first, so jobs of one task finishing at once can't each
    see the other still running and leave the task "running" for ever.
    """
    task = (await db.execute(
        select(Task).where(Task.id == task_id).with_for_update()
    )).scalar_one_or_none()
    if task is None:
        return None
    jobs = (await db.execute(
        select(CrawlJob).where(CrawlJob.task_id == task_id).order_by(CrawlJob.id)
        .execution_options(populate_existing=True)
    )).scalars().all()
    if not jobs:
        return task

    task.files_found = sum(j.files_seen for j in jobs)
    task.files_processed = sum(j.processed for j in jobs)
    task.skipped_duplicates = sum(j.skipped for j in jobs)
    task.crawl_failures = sum(j.failure_count for j in jobs)
    failed = [j for j in jobs if j.status == "failed"]
    request_failures = [item for j in jobs for item in (j.failed_urls or [])]
    combined = request_failures + [{"url": j.url, "error": j.error or ""} for j in failed]
    task.crawl_errors = str(combined) if combined else None

    statuses = {j.status for j in jobs}
    now = _now()
    if task.status == "cancelled":
        return task
    if statuses <= set(TERMINAL):
        if statuses == {"cancelled"}:
            task.status = "cancelled"
        else:
            errors = sum(j.errors for j in jobs)
            parts = []
            if failed:
                parts.append("URLs that failed all retries: " + ", ".join(j.url for j in failed))
            if errors:
                parts.append(f"{errors} file(s) failed to process")
            task.status = "failed" if parts else "completed"
            task.error_message = "; ".join(parts) or None
        task.completed_at = task.completed_at or now
    elif statuses == {"queued"} and task.started_at is None:
        task.status = "pending"
    else:
        task.status = "running"
        task.started_at = task.started_at or now
    await db.flush()
    return task


def result_key(source_url: str, sha256: str | None) -> str:
    """The same for a file on every attempt of a job: source URL plus content hash."""
    return hashlib.sha256(f"{source_url}\n{sha256 or 'error'}".encode("utf-8")).hexdigest()


def job_settings() -> dict:
    """The panel values an agent crawls with, taken when it claims the job."""
    from app.services import runtime_settings as rs
    return {p.key: getattr(settings, p.key) for p in rs.PANEL if p.section in AGENT_SECTIONS}
