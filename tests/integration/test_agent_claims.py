"""
Agents claiming at the same moment, each on its own database connection, never get
the same job, nor two jobs for one host.
"""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.agent import Agent
from app.models.crawl_job import CrawlJob
from app.models.project import Project
from app.models.task import Task
from app.services import agent_service

pytestmark = pytest.mark.integration


async def _setup(engine, urls, agents=8):
    async with AsyncSession(engine, expire_on_commit=False) as db:
        project = Project(name="claims")
        db.add(project)
        await db.flush()
        task = Task(project_id=project.id, task_type="crawl", status="pending")
        db.add(task)
        await db.flush()
        agent_service.add_jobs(db, task, urls, {})
        rows = [Agent(name=f"agent-{i}", token_hash=f"{i:064d}", status="active", labels=[],
                      capacity=10)
                for i in range(agents)]
        db.add_all(rows)
        await db.commit()
        return task.id, [a.id for a in rows]


async def _claim_all(engine, agent_ids, rounds=1):
    async def one(agent_id):
        got = []
        for _ in range(rounds):
            async with AsyncSession(engine, expire_on_commit=False) as db:
                agent = await db.get(Agent, agent_id)
                job = await agent_service.claim(db, agent)
                await db.commit()
                if job is not None:
                    got.append((job.id, job.host))
        return got
    return [j for got in await asyncio.gather(*(one(a) for a in agent_ids)) for j in got]


async def test_concurrent_claims_never_share_a_job(test_engine):
    urls = [f"https://site{i}.example/" for i in range(12)]
    task_id, agents = await _setup(test_engine, urls)

    claimed = await _claim_all(test_engine, agents, rounds=3)

    ids = [job_id for job_id, _ in claimed]
    assert len(ids) == len(set(ids)) == 12
    async with AsyncSession(test_engine) as db:
        leased = (await db.execute(select(func.count()).select_from(CrawlJob)
                                   .where(CrawlJob.status == "leased"))).scalar_one()
        task = await db.get(Task, task_id)
    assert leased == 12 and task.status == "running"


async def test_concurrent_claims_lease_one_job_per_host(test_engine):
    urls = [f"https://same.example/{i}" for i in range(6)] + ["https://other.example/"]
    _, agents = await _setup(test_engine, urls)

    claimed = await _claim_all(test_engine, agents)

    hosts = sorted(host for _, host in claimed)
    assert hosts == ["other.example", "same.example"]


async def test_sweep_and_claim_together_requeue_an_expired_job_once(test_engine):
    _, agents = await _setup(test_engine, ["https://example.com/"], agents=4)
    first = await _claim_all(test_engine, agents[:1])
    async with AsyncSession(test_engine) as db:
        await db.execute(update(CrawlJob).values(
            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))
        await db.commit()

    async def sweep():
        async with AsyncSession(test_engine) as db:
            n = await agent_service.requeue_expired(db)
            await db.commit()
            return n

    results = await asyncio.gather(sweep(), sweep(), _claim_all(test_engine, agents[1:]))
    reclaimed = results[2]
    assert len(reclaimed) == 1 and reclaimed[0][0] == first[0][0]
    async with AsyncSession(test_engine) as db:
        job = (await db.execute(select(CrawlJob))).scalar_one()
    assert job.status == "leased" and job.attempt == 2


async def test_options_left_out_get_their_defaults(test_engine, monkeypatch):
    """A crawl started with only some options gives agents a complete, valid set."""
    from app.schemas.agent import JobOptions
    from app.services.crawl_dispatch import dispatch_crawl
    from config import settings
    monkeypatch.setattr(settings, "CRAWL_BACKEND", "agent")
    async with AsyncSession(test_engine, expire_on_commit=False) as db:
        project = Project(name="defaults")
        db.add(project)
        await db.flush()
        task = await dispatch_crawl(db, project_id=project.id, created_by_user_id=None,
                                    urls=["https://example.com/"], options={"depth_limit": 1})
        await db.commit()
        job = (await db.execute(select(CrawlJob).where(CrawlJob.task_id == task.id))).scalar_one()
    opts = JobOptions(**job.options)
    assert (opts.full_download, opts.retain_files, opts.deduplicate, opts.depth_limit) == \
        (False, False, True, 1)
    assert opts.robotstxt_obey is None   # still "use the setting"
