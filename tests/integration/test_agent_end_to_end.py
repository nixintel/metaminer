"""
The real crawl agent against the real API, crawling a local test site.

The agent runs in this process (its Scrapy crawls in spawned children, as in
production), talking to the FastAPI app over httpx's ASGI transport. The API uses
its own sessions on the test database, so agent calls run concurrently, as they
would for real. Needs Postgres and exiftool.
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.agent.client import AgentClient
from app.agent.settings import AgentSettings
from app.agent.worker import Agent
from app.models.crawl_job import AgentResult, CrawlJob
from app.models.file_submission import FileSubmission
from app.models.log_entry import LogEntry
from app.models.project import Project
from app.models.task import Task
from app.services import agent_service
from app.services.crawl_dispatch import dispatch_crawl
from tests.crawler.conftest import Route, html, site  # noqa: F401  (site is a fixture)

pytestmark = [pytest.mark.integration, pytest.mark.local]

BASE = "http://central.test"


def slow(body: bytes, seconds: float):
    def route(site, record):
        time.sleep(seconds)
        return Route(content_type="text/plain", body=body)
    return route


@pytest.fixture
def server(test_engine, monkeypatch, tmp_path):
    from app.database import get_db
    from app.extraction import settings as extraction_settings
    from app.main import app
    from app.services import runtime_settings, storage
    from config import settings

    for key in runtime_settings.BY_KEY:
        monkeypatch.setattr(settings, key, getattr(settings, key))
    monkeypatch.setattr(runtime_settings, "_overrides", {})
    # The agent registers its own extraction settings; put the server's back after.
    monkeypatch.setattr(extraction_settings, "_active", extraction_settings._active)
    for key, value in {
        "CRAWL_BACKEND": "agent", "CRAWLER_ALLOWED_INTERNAL_TARGETS": ["127.0.0.0/8"],
        "CRAWLER_DOWNLOAD_DELAY": 0, "CRAWLER_AUTOTHROTTLE_ENABLED": False,
        "CRAWLER_RETRY_TIMES": 1, "CRAWLER_DOWNLOAD_TIMEOUT": 20,
        "CRAWLER_CONCURRENT_REQUESTS": 2, "CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN": 2,
        "PDF_MODE_ENABLED": False, "TEMP_DIR": tmp_path / "server-temp",
        "RETAINED_FILES_DIR": tmp_path / "retained", "RETAINED_STORAGE": "local",
        "AGENT_HEARTBEAT_SECONDS": 1, "AGENT_LEASE_SECONDS": 20,
    }.items():
        monkeypatch.setattr(settings, key, value)
    storage._store_for.cache_clear()

    async def test_db():
        async with AsyncSession(test_engine, expire_on_commit=False) as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = test_db
    yield SimpleNamespace(app=app, engine=test_engine, tmp=tmp_path, settings=settings)
    app.dependency_overrides.clear()
    storage._store_for.cache_clear()


async def query(server, stmt):
    async with AsyncSession(server.engine) as db:
        return (await db.execute(stmt)).scalars().all()


async def new_crawl(server, urls, **options) -> int:
    async with AsyncSession(server.engine, expire_on_commit=False) as db:
        project = Project(name=f"e2e-{time.monotonic_ns()}")
        db.add(project)
        await db.flush()
        task = await dispatch_crawl(db, project_id=project.id, created_by_user_id=None,
                                    urls=urls, options={"deduplicate": True, **options})
        await db.commit()
        return task.id


async def new_agent(server, name, **over) -> Agent:
    async with AsyncSession(server.engine) as db:
        token = await agent_service.create_enrolment(db, name)
        await db.commit()
    settings = AgentSettings(API_URL=BASE, ENROLMENT_TOKEN=token, STATE_DIR=server.tmp / name,
                             POLL_SECONDS=0.2, **over)
    api = AgentClient(BASE, transport=httpx.ASGITransport(app=server.app))
    return Agent(settings, api)


async def wait_for(check, running=None, timeout=60.0, every=0.2):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if running is not None and running.done():
            running.result()          # raises what killed the agent
            raise AssertionError("the agent stopped")
        result = await check()
        if result:
            return result
        await asyncio.sleep(every)
    raise AssertionError(f"timed out after {timeout}s waiting for {check.__name__}")


async def task_status(server, task_id):
    return (await query(server, select(Task.status).where(Task.id == task_id)))[0]


async def submissions(server, task_id):
    return await query(server, select(FileSubmission).where(FileSubmission.task_id == task_id))


async def stop(agent, running):
    agent.request_stop()
    await asyncio.wait_for(running, 60)


async def kill(agent, running):
    """Like a crash: no hand-back, no goodbye. The job's lease is left to run out."""
    for _, task in list(agent.runs.values()):
        task.cancel()
    running.cancel()
    await asyncio.gather(running, *(t for _, t in agent.runs.values()), return_exceptions=True)


# ── Tests ─────────────────────────────────────────────────────────────────────

async def test_agent_crawls_extracts_and_keeps_files(server, site):
    site.routes["/"] = html("/a.txt", "/docs/b.txt", "/page.html")
    site.routes["/page.html"] = html("/a.txt")
    site.routes["/a.txt"] = Route(content_type="text/plain", body=b"alpha file")
    site.routes["/docs/b.txt"] = Route(content_type="text/plain", body=b"bravo file", headers={"ETag": '"b1"'})
    task_id = await new_crawl(server, [site.url("/")], allowed_file_types=["txt"], retain_files=True)

    agent = await new_agent(server, "e2e-one")
    running = asyncio.create_task(agent.run())
    async def completed():
        return await task_status(server, task_id) in ("completed", "failed")
    await wait_for(completed, running)
    await stop(agent, running)

    assert await task_status(server, task_id) == "completed"
    subs = await submissions(server, task_id)
    assert sorted(s.source_url for s in subs) == [site.url("/a.txt"), site.url("/docs/b.txt")]
    by_url = {s.source_url: s for s in subs}
    assert by_url[site.url("/docs/b.txt")].http_etag == "b1"
    for s in subs:
        assert s.retained and open(s.retained_path, "rb").read() in (b"alpha file", b"bravo file")
    task = (await query(server, select(Task).where(Task.id == task_id)))[0]
    assert (task.files_found, task.files_processed) == (2, 2)
    # Registered once; the saved token is private to the agent's user.
    token_file = agent.settings.token_file
    assert token_file.read_text().startswith("mma_")
    if sys.platform != "win32":
        assert oct(os.stat(token_file).st_mode & 0o777) == "0o600"
    assert agent.spool.size == 0


async def test_killed_agents_job_moves_on_without_duplicates(server, site):
    names = [f"/f{i}.txt" for i in range(6)]
    site.routes["/"] = html(*names)
    for i, n in enumerate(names):
        site.routes[n] = slow(f"file number {i}".encode(), 0.6)
    server.settings.CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN = 1
    server.settings.CRAWLER_CONCURRENT_REQUESTS = 1
    task_id = await new_crawl(server, [site.url("/")], allowed_file_types=["txt"])

    first = await new_agent(server, "e2e-doomed", BATCH_SIZE=1)
    running = asyncio.create_task(first.run())
    async def some_saved():
        return len(await submissions(server, task_id)) >= 2
    await wait_for(some_saved, running)
    await kill(first, running)
    saved_by_first = len(await submissions(server, task_id))
    assert saved_by_first < 6, "the first agent finished before it could be killed"

    async with AsyncSession(server.engine) as db:      # its lease runs out
        await db.execute(update(CrawlJob).values(lease_expires_at=func.now()))
        await db.commit()
    second = await new_agent(server, "e2e-heir")
    running = asyncio.create_task(second.run())
    async def completed():
        return await task_status(server, task_id) == "completed"
    await wait_for(completed, running, timeout=90)
    await stop(second, running)

    subs = await submissions(server, task_id)
    assert len(subs) == 6 and len({s.source_url for s in subs}) == 6
    job = (await query(server, select(CrawlJob).where(CrawlJob.task_id == task_id)))[0]
    assert job.attempt == 2 and job.processed == 6
    receipts = await query(server, select(AgentResult.outcome).where(AgentResult.job_id == job.id))
    assert sorted(receipts) == ["processed"] * 6


async def test_cancel_stops_the_agent_within_a_heartbeat(server, site):
    names = [f"/s{i}.txt" for i in range(30)]
    site.routes["/"] = html(*names)
    for n in names:
        site.routes[n] = slow(b"slow file", 0.5)
    server.settings.CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN = 1
    task_id = await new_crawl(server, [site.url("/")], allowed_file_types=["txt"])

    agent = await new_agent(server, "e2e-cancel", BATCH_SIZE=1)
    running = asyncio.create_task(agent.run())
    async def one_saved():
        return len(await submissions(server, task_id)) >= 1
    await wait_for(one_saved, running)

    async with AsyncSession(server.engine) as db:      # what DELETE /tasks/{id} does
        await agent_service.cancel_jobs(db, task_id)
        await db.execute(update(Task).where(Task.id == task_id).values(status="cancelled"))
        await db.commit()
    cancelled_at = time.monotonic()
    async def agent_idle():
        return not agent.runs
    await wait_for(agent_idle, running, timeout=10)
    took = time.monotonic() - cancelled_at
    requests_then = len(site.requests)
    await asyncio.sleep(1.5)

    assert took < 1 + 3, f"cancel took {took:.1f}s with a 1s heartbeat"
    assert len(site.requests) <= requests_then + 1, "the crawl kept going after the cancel"
    job = (await query(server, select(CrawlJob).where(CrawlJob.task_id == task_id)))[0]
    assert job.status == "cancelled"
    assert 1 <= len(await submissions(server, task_id)) < 30   # what arrived first is kept
    await stop(agent, running)


async def test_shutdown_hands_the_job_back(server, site):
    names = [f"/h{i}.txt" for i in range(20)]
    site.routes["/"] = html(*names)
    for n in names:
        site.routes[n] = slow(b"slow file", 0.5)
    server.settings.CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN = 1
    task_id = await new_crawl(server, [site.url("/")], allowed_file_types=["txt"])

    agent = await new_agent(server, "e2e-leaving", SHUTDOWN_GRACE_SECONDS=0.5, BATCH_SIZE=1)
    running = asyncio.create_task(agent.run())
    async def one_saved():
        return len(await submissions(server, task_id)) >= 1
    await wait_for(one_saved, running)
    await stop(agent, running)                         # as on SIGTERM

    job = (await query(server, select(CrawlJob).where(CrawlJob.task_id == task_id)))[0]
    assert (job.status, job.attempt, job.agent_id) == ("queued", 0, None)
    assert job.error == "Handed back by its agent"


async def test_unreachable_start_url_fails_without_retrying(server):
    task_id = await new_crawl(server, ["http://127.0.0.1:9/"])    # nothing listens on port 9

    agent = await new_agent(server, "e2e-refused")
    running = asyncio.create_task(agent.run())
    async def finished():
        return await task_status(server, task_id) == "failed"
    await wait_for(finished, running)
    await stop(agent, running)

    job = (await query(server, select(CrawlJob).where(CrawlJob.task_id == task_id)))[0]
    assert job.attempt == 1 and job.status == "failed"
    assert "Start URL failed" in job.error
    warnings = await query(server, select(LogEntry.message).where(LogEntry.task_id == task_id))
    assert any("127.0.0.1:9" in m for m in warnings)   # the crawl's own warnings reach the task log


class FlakyResults(httpx.AsyncBaseTransport):
    """The API, except that result batches get 503 while `down` is set."""

    def __init__(self, app):
        self.inner = httpx.ASGITransport(app=app)
        self.down = True
        self.refused = 0

    async def handle_async_request(self, request):
        if self.down and request.url.path.endswith("/results"):
            self.refused += 1
            return httpx.Response(503, json={"detail": "down for maintenance"})
        return await self.inner.handle_async_request(request)


async def test_results_wait_in_the_spool_through_an_outage(server, site, monkeypatch):
    import app.agent.client as client_mod
    import app.agent.worker as worker_mod
    monkeypatch.setattr(worker_mod, "backoff", lambda attempt, cap=60.0: 0.2)
    monkeypatch.setattr(client_mod, "backoff", lambda attempt, cap=60.0: 0.2)
    names = [f"/o{i}.txt" for i in range(4)]
    site.routes["/"] = html(*names)
    for i, n in enumerate(names):
        site.routes[n] = Route(content_type="text/plain", body=f"outage file {i}".encode())
    task_id = await new_crawl(server, [site.url("/")], allowed_file_types=["txt"])

    agent = await new_agent(server, "e2e-outage", BATCH_SIZE=1)
    flaky = FlakyResults(server.app)
    agent.api = AgentClient(BASE, transport=flaky)
    running = asyncio.create_task(agent.run())
    async def all_spooled():
        return len(agent.spool.batches()) == 4
    await wait_for(all_spooled, running)
    assert await submissions(server, task_id) == [] and flaky.refused > 0
    assert await task_status(server, task_id) == "running"   # not reported done while unsent

    flaky.down = False
    async def completed():
        return await task_status(server, task_id) == "completed"
    await wait_for(completed, running)
    await stop(agent, running)
    assert len(await submissions(server, task_id)) == 4
    assert agent.spool.size == 0
