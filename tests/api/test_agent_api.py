"""
The crawl agent API (/agent/v1): enrolment, token separation, leases, results,
uploads, cancel, and the parent task's status.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import func, select, update

from app.models.crawl_job import AgentResult, CrawlJob
from app.models.file_submission import FileSubmission
from app.models.log_entry import LogEntry
from app.models.task import Task
from app.services import agent_service
from config import settings

pytestmark = pytest.mark.integration

A = "/agent/v1"
V1 = "/api/v1"


def extraction(name="a.pdf", content=b"%PDF-1.4 hello"):
    return {
        "schema_version": 1, "file_name": name, "file_size": len(content),
        "sha256": hashlib.sha256(content).hexdigest(), "exiftool_version": "12.76",
        "variants": [{"variant": None, "metadata": {
            "FileType": "PDF", "MIMEType": "application/pdf", "Author": "Agent Smith"}}],
    }


def result(url="https://example.com/a.pdf", **kw):
    return {"source_url": url, "result": extraction(**kw)}


class AgentClient:
    def __init__(self, client, token):
        self.client, self.token = client, token

    @property
    def headers(self):
        return {"Authorization": f"Bearer {self.token}"}

    async def post(self, path, headers=None, **kw):
        return await self.client.post(A + path, headers={**self.headers, **(headers or {})}, **kw)

    async def claim(self):
        return await self.post("/jobs/claim")

    async def claim_job(self) -> dict:
        resp = await self.claim()
        assert resp.status_code == 200, resp.text
        assert resp.json()["action"] == "run"
        return resp.json()["job"]

    async def job(self, job, what, **body):
        return await self.post(f"/jobs/{job['job_id']}/{what}", json={"lease_id": job["lease_id"], **body})


@pytest.fixture
def agent_backend(stubs, monkeypatch):
    monkeypatch.setattr(settings, "CRAWL_BACKEND", "agent")
    monkeypatch.setattr(settings, "RETAINED_FILES_DIR", settings.TEMP_DIR.parent / "retained")


async def enrol(session_factory, name, labels=None) -> str:
    async with session_factory() as db:
        token = await agent_service.create_enrolment(db, name, labels)
        await db.commit()
    return token


@pytest.fixture
def make_agent(client, session_factory):
    async def _make(name="agent-1", capacity=1, labels=None) -> AgentClient:
        token = await enrol(session_factory, name, labels)
        resp = await client.post(f"{A}/register", headers={"Authorization": f"Bearer {token}"},
                                 json={"version": "0.1.0", "capacity": capacity})
        assert resp.status_code == 201, resp.text
        assert resp.json()["token"].startswith("mma_")
        return AgentClient(client, resp.json()["token"])
    return _make


async def start_crawl(client, seed, urls, persona="editor", **options):
    resp = await client.post(f"{V1}/crawl", headers=seed.headers(persona),
                             json={"project_id": seed.a.id, "urls": urls, **options})
    assert resp.status_code == 202, resp.text
    return resp.json()


async def get_task(client, seed, task_id):
    resp = await client.get(f"{V1}/tasks/{task_id}", headers=seed.headers("editor"))
    return resp.json()


async def count(session_factory, stmt):
    async with session_factory() as db:
        return (await db.execute(stmt)).scalar_one()


async def expire(session_factory, job_id):
    async with session_factory() as db:
        await db.execute(update(CrawlJob).where(CrawlJob.id == job_id).values(
            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))
        await db.commit()


# ── Enrolment and tokens ──────────────────────────────────────────────────────

async def test_enrolment_token_works_once(client, seed, session_factory):
    token = await enrol(session_factory, "once")
    headers = {"Authorization": f"Bearer {token}"}
    first = await client.post(f"{A}/register", headers=headers, json={})
    assert first.status_code == 201
    again = await client.post(f"{A}/register", headers=headers, json={})
    assert again.status_code == 401


async def test_expired_enrolment_is_refused(client, seed, session_factory):
    async with session_factory() as db:
        token = await agent_service.create_enrolment(db, "late", hours=-1)
        await db.commit()
    resp = await client.post(f"{A}/register", headers={"Authorization": f"Bearer {token}"}, json={})
    assert resp.status_code == 401


async def test_agent_and_user_tokens_only_work_on_their_own_api(client, seed, make_agent):
    agent = await make_agent()
    assert (await client.get(f"{V1}/auth/me", headers=agent.headers)).status_code == 401
    assert (await client.get(f"{V1}/tasks", headers=agent.headers)).status_code == 401
    for persona in ("viewer", "admin"):
        resp = await client.post(f"{A}/jobs/claim", headers=seed.headers(persona))
        assert resp.status_code == 401
        resp = await client.post(f"{A}/register", headers=seed.headers(persona), json={})
        assert resp.status_code == 401
    # An agent token isn't an enrolment token either.
    assert (await client.post(f"{A}/register", headers=agent.headers, json={})).status_code == 401


async def test_revoked_agent_is_refused_and_its_job_requeued(client, seed, session_factory,
                                                             agent_backend, make_agent):
    agent = await make_agent("doomed")
    await start_crawl(client, seed, ["https://example.com/"])
    job = await agent.claim_job()
    async with session_factory() as db:
        await agent_service.set_status(db, "doomed", "revoked")
        await db.commit()
    assert (await agent.claim()).status_code == 401
    other = await make_agent("heir")
    again = await other.claim_job()
    assert again["job_id"] == job["job_id"] and again["attempt"] == 2


# ── Dispatch and claims ───────────────────────────────────────────────────────

async def test_agent_backend_queues_one_job_per_url(client, seed, session_factory, stubs,
                                                    agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/", "https://example.org/x"],
                             depth_limit=2, retain_files=True)
    assert stubs.celery["run_crawl_task"].calls == []
    assert task["status"] == "pending"
    assert await count(session_factory, select(func.count()).select_from(CrawlJob)
                       .where(CrawlJob.task_id == task["id"])) == 2

    agent = await make_agent(capacity=2)
    job = await agent.claim_job()
    assert job["url"] == "https://example.com/"
    assert job["options"]["depth_limit"] == 2 and job["options"]["retain_files"] is True
    assert job["settings"]["CRAWLER_DOWNLOAD_DELAY"] == settings.CRAWLER_DOWNLOAD_DELAY
    assert "PASSWORD_MIN_LENGTH" not in job["settings"]   # only crawl settings go to agents
    assert job["lease_seconds"] == settings.AGENT_LEASE_SECONDS
    assert (await get_task(client, seed, task["id"]))["status"] == "running"


async def test_celery_backend_is_unchanged(client, seed, session_factory, stubs):
    await start_crawl(client, seed, ["https://example.com/"])
    assert len(stubs.celery["run_crawl_task"].calls) == 1
    assert await count(session_factory, select(func.count()).select_from(CrawlJob)) == 0


async def test_one_leased_job_per_host(client, seed, agent_backend, make_agent):
    await start_crawl(client, seed, ["https://example.com/a", "https://EXAMPLE.com./b",
                                     "https://example.net/"])
    first, second = await make_agent("one"), await make_agent("two")
    got = [await first.claim_job(), await second.claim_job()]
    assert [j["url"] for j in got] == ["https://example.com/a", "https://example.net/"]
    third = await make_agent("three")
    assert (await third.claim()).status_code == 204   # example.com is busy
    await first.job(got[0], "complete")
    assert (await third.claim_job())["url"] == "https://EXAMPLE.com./b"


async def test_capacity_and_drain(client, seed, session_factory, agent_backend, make_agent):
    await start_crawl(client, seed, ["https://a.example/", "https://b.example/"])
    agent = await make_agent("busy", capacity=1)
    job = await agent.claim_job()
    assert (await agent.claim()).status_code == 204
    async with session_factory() as db:
        await agent_service.set_status(db, "busy", "draining")
        await db.commit()
    assert (await agent.job(job, "heartbeat")).json()["action"] == "drain"
    assert (await agent.claim()).json() == {"action": "drain", "job": None}


async def test_jobs_need_the_agents_labels(client, seed, session_factory, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/"])
    async with session_factory() as db:
        await db.execute(update(CrawlJob).where(CrawlJob.task_id == task["id"])
                         .values(required_labels=["uk"]))
        await db.commit()
    assert (await (await make_agent("plain")).claim()).status_code == 204
    assert (await (await make_agent("uk-1", labels=["uk", "fast"])).claim()).status_code == 200


# ── Leases ────────────────────────────────────────────────────────────────────

async def test_expired_lease_cant_write(client, seed, session_factory, agent_backend, make_agent):
    await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    await expire(session_factory, job["job_id"])
    for what, body in (("heartbeat", {}), ("results", {"results": [result()]}),
                       ("logs", {"entries": [{"level": "INFO", "message": "x"}]}),
                       ("complete", {}), ("fail", {"error": "x"})):
        resp = await agent.job(job, what, **body)
        assert resp.status_code == 409, (what, resp.text)
    assert await count(session_factory, select(func.count()).select_from(FileSubmission)
                       .where(FileSubmission.source_url == "https://example.com/a.pdf")) == 0


async def test_wrong_lease_or_other_agents_job_is_refused(client, seed, agent_backend, make_agent):
    await start_crawl(client, seed, ["https://example.com/", "https://example.org/"])
    mine, theirs = await make_agent("mine"), await make_agent("theirs")
    job, _ = await mine.claim_job(), await theirs.claim_job()
    assert (await mine.job({**job, "lease_id": "0" * 32}, "heartbeat")).status_code == 409
    assert (await theirs.job(job, "heartbeat")).status_code == 409
    assert (await mine.job(job, "heartbeat")).json()["action"] == "continue"


async def test_expired_job_moves_to_another_agent_without_duplicates(
        client, seed, session_factory, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/"])
    first = await make_agent("first")
    job = await first.claim_job()
    batch = {"results": [result("https://example.com/a.pdf"), result("https://example.com/b.pdf",
                                                                     name="b.pdf", content=b"%PDF b")]}
    resp = await first.job(job, "results", **batch)
    assert [r["outcome"] for r in resp.json()["receipts"]] == ["processed", "processed"]

    await expire(session_factory, job["job_id"])          # the first agent dies
    second = await make_agent("second")
    retry = await second.claim_job()
    assert retry["job_id"] == job["job_id"] and retry["attempt"] == 2
    resp = await second.job(retry, "results", **batch)     # it starts again from the top
    assert [r["outcome"] for r in resp.json()["receipts"]] == ["duplicate", "duplicate"]
    assert (await second.job(retry, "complete", files_seen=2)).json() == {"status": "completed"}

    assert await count(session_factory, select(func.count()).select_from(FileSubmission)
                       .where(FileSubmission.task_id == task["id"])) == 2
    t = await get_task(client, seed, task["id"])
    assert (t["status"], t["files_processed"], t["files_found"]) == ("completed", 2, 2)


async def test_lease_runs_out_after_max_attempts(client, seed, session_factory, agent_backend,
                                                 make_agent, monkeypatch):
    monkeypatch.setattr(settings, "AGENT_JOB_MAX_ATTEMPTS", 2)
    task = await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    for _ in range(2):
        job = await agent.claim_job()
        await expire(session_factory, job["job_id"])
    assert (await agent.claim()).status_code == 204
    t = await get_task(client, seed, task["id"])
    assert t["status"] == "failed"
    assert "URLs that failed all retries: https://example.com/" in t["error_message"]


# ── Results ───────────────────────────────────────────────────────────────────

async def test_same_batch_twice_is_saved_once(client, seed, session_factory, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    batch = {"results": [result()]}
    first = (await agent.job(job, "results", **batch)).json()["receipts"]
    second = (await agent.job(job, "results", **batch)).json()["receipts"]
    assert first[0]["outcome"] == "processed" and second[0]["outcome"] == "duplicate"
    assert first[0]["result_key"] == second[0]["result_key"]
    async with session_factory() as db:
        subs = (await db.execute(select(FileSubmission).where(FileSubmission.task_id == task["id"]))
                ).scalars().all()
    assert len(subs) == 1
    # The project is the job's, whatever the agent might claim.
    assert subs[0].project_id == seed.a.id and subs[0].source_url == "https://example.com/a.pdf"
    assert subs[0].submission_mode == "crawl"


async def test_results_are_validated(client, seed, agent_backend, make_agent):
    await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    bad = [
        {"results": [{**result(), "project_id": seed.b.id}]},                 # unknown field
        {"results": [{"source_url": "https://x/", "result": {**extraction(), "sha256": "nope"}}]},
        {"results": [{"source_url": "https://x/"}]},                          # neither result nor error
        {"results": [result()] * 51},                                         # too many
        {"results": []},
    ]
    for body in bad:
        assert (await agent.job(job, "results", **body)).status_code == 422


async def test_unchanged_files_and_agent_errors_are_counted(client, seed, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    resp = await agent.job(job, "results", results=[
        {**result(), "etag": '"v1"'},
        {"source_url": "https://example.com/broken.pdf", "error": "exiftool timed out"},
    ])
    assert [r["outcome"] for r in resp.json()["receipts"]] == ["processed", "error"]
    await agent.job(job, "complete")

    # A later crawl of the same URL with the same ETag skips it.
    task2 = await start_crawl(client, seed, ["https://example.com/"])
    job2 = await agent.claim_job()
    resp = await agent.job(job2, "results", results=[{**result(content=b"%PDF changed"), "etag": '"v1"'}])
    assert resp.json()["receipts"][0]["outcome"] == "skipped"
    await agent.job(job2, "complete")

    t = await get_task(client, seed, task["id"])
    assert t["status"] == "failed" and "1 file(s) failed to process" in t["error_message"]
    t2 = await get_task(client, seed, task2["id"])
    assert (t2["status"], t2["skipped_duplicates"]) == ("completed", 1)


async def test_logs_are_saved_against_the_task(client, seed, session_factory, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent("logger")
    job = await agent.claim_job()
    resp = await agent.job(job, "logs", entries=[{"level": "WARNING", "message": "slow site",
                                                  "logger": "spider"}])
    assert resp.status_code == 204
    async with session_factory() as db:
        row = (await db.execute(select(LogEntry).where(LogEntry.task_id == task["id"],
                                                       LogEntry.message == "slow site"))).scalar_one()
    assert row.logger_name == "agent.logger.spider" and row.level == "WARNING"
    bad = await agent.job(job, "logs", entries=[{"level": "CRITICAL", "message": "x"}])
    assert bad.status_code == 422


async def test_oversized_bodies_are_refused(client, seed, agent_backend, make_agent):
    await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    resp = await agent.post(f"/jobs/{job['job_id']}/heartbeat",
                            content=b'{"lease_id": "' + b"x" * (70 * 1024) + b'"}',
                            headers={"Content-Type": "application/json"})
    assert resp.status_code == 413


# ── Retained files ────────────────────────────────────────────────────────────

async def test_local_upload_is_retained(client, seed, session_factory, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/"], retain_files=True)
    agent = await make_agent()
    job = await agent.claim_job()
    content = b"%PDF-1.4 keep me"
    ex = extraction(content=content)
    resp = await agent.job(job, "upload-url", sha256=ex["sha256"], file_name="a.pdf", size=len(content))
    assert resp.status_code == 200, resp.text
    up = resp.json()
    assert up["url"] == f"{A}/jobs/{job['job_id']}/uploads/{up['upload_id']}"

    wrong = await client.put(up["url"], params={"lease_id": job["lease_id"]}, headers=agent.headers,
                             content=b"%PDF-1.4 not it!")
    assert wrong.status_code == 422
    ok = await client.put(up["url"], params={"lease_id": job["lease_id"]}, headers=agent.headers,
                          content=content)
    assert ok.status_code == 204, ok.text

    resp = await agent.job(job, "results", results=[{**result(content=content),
                                                     "upload_id": up["upload_id"]}])
    assert resp.json()["receipts"][0]["outcome"] == "processed"
    async with session_factory() as db:
        sub = (await db.execute(select(FileSubmission).where(FileSubmission.task_id == task["id"]))
               ).scalar_one()
    assert sub.retained and Path(sub.retained_path).read_bytes() == content


async def test_uploads_only_for_crawls_that_keep_files(client, seed, agent_backend, make_agent):
    await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    resp = await agent.job(job, "upload-url", sha256="a" * 64, file_name="a.pdf", size=3)
    assert resp.status_code == 400


async def test_s3_upload_url_is_presigned_for_the_jobs_project(client, seed, session_factory,
                                                               agent_backend, make_agent, monkeypatch):
    import boto3
    from moto import mock_aws
    from app.services import storage

    for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(var, "testing")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="mm-test")
        monkeypatch.setattr(settings, "RETAINED_STORAGE", "s3")
        monkeypatch.setattr(settings, "S3_BUCKET", "mm-test")
        monkeypatch.setattr(settings, "S3_REGION", "us-east-1")
        storage._store_for.cache_clear()
        try:
            task = await start_crawl(client, seed, ["https://example.com/"], retain_files=True)
            agent = await make_agent()
            job = await agent.claim_job()
            content = b"%PDF-1.4 to the bucket"
            ex = extraction(content=content)
            resp = await agent.job(job, "upload-url", sha256=ex["sha256"], file_name="../a.pdf",
                                   size=len(content))
            up = resp.json()
            key = f"retained/{seed.a.id}/{ex['sha256']}/a.pdf"
            assert up["url"].startswith("https://mm-test.s3.amazonaws.com/" + key)
            boto3.client("s3", region_name="us-east-1").put_object(Bucket="mm-test", Key=key, Body=content)

            resp = await agent.job(job, "results", results=[{**result(content=content),
                                                             "upload_id": up["upload_id"]}])
            assert resp.json()["receipts"][0]["outcome"] == "processed"
            async with session_factory() as db:
                sub = (await db.execute(select(FileSubmission)
                                        .where(FileSubmission.task_id == task["id"]))).scalar_one()
            assert sub.retained_path == f"s3://mm-test/{key}"
        finally:
            storage._store_for.cache_clear()


# ── Finishing, failing and cancelling ─────────────────────────────────────────

async def test_fail_requeues_until_out_of_attempts(client, seed, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    assert (await agent.job(job, "fail", error="timeout")).json() == {"status": "queued"}
    job = await agent.claim_job()
    assert (await agent.job(job, "fail", error="DNS lookup failed", retryable=False)).json() == \
        {"status": "failed"}
    t = await get_task(client, seed, task["id"])
    assert t["status"] == "failed" and "https://example.com/" in t["crawl_errors"]


async def test_release_hands_the_job_back_without_using_an_attempt(client, seed, agent_backend,
                                                                   make_agent, monkeypatch):
    monkeypatch.setattr(settings, "AGENT_JOB_MAX_ATTEMPTS", 1)
    task = await start_crawl(client, seed, ["https://example.com/"])
    first = await make_agent("leaving")
    job = await first.claim_job()
    assert (await first.job(job, "release")).json() == {"status": "queued"}
    assert (await first.job(job, "heartbeat")).status_code == 409   # the lease is gone
    again = await (await make_agent("staying")).claim_job()
    assert again["job_id"] == job["job_id"] and again["attempt"] == 1
    assert (await get_task(client, seed, task["id"]))["status"] == "running"


async def test_task_completes_when_every_job_has(client, seed, agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://a.example/", "https://b.example/"])
    agent = await make_agent(capacity=2)
    one, two = await agent.claim_job(), await agent.claim_job()
    await agent.job(one, "complete", files_seen=3, failure_count=1,
                    failed_urls=[{"url": "https://a.example/x", "error": "404"}])
    assert (await get_task(client, seed, task["id"]))["status"] == "running"
    await agent.job(two, "complete", files_seen=2)
    t = await get_task(client, seed, task["id"])
    assert (t["status"], t["files_found"], t["crawl_failures"]) == ("completed", 5, 1)
    assert t["completed_at"] is not None and "a.example/x" in t["crawl_errors"]


async def test_cancel_reaches_the_agent_at_its_next_heartbeat(client, seed, session_factory,
                                                              agent_backend, make_agent):
    task = await start_crawl(client, seed, ["https://example.com/", "https://example.org/"])
    agent = await make_agent()
    job = await agent.claim_job()
    await agent.job(job, "results", results=[result()])

    resp = await client.delete(f"{V1}/tasks/{task['id']}", headers=seed.headers("editor"))
    assert resp.status_code == 204
    assert (await agent.job(job, "results", results=[result("https://example.com/b.pdf")])
            ).status_code == 409
    beat = await agent.job(job, "heartbeat")
    assert beat.json()["action"] == "cancel"
    assert (await agent.job(job, "heartbeat")).status_code == 409   # the lease is gone
    assert (await agent.claim()).status_code == 204                 # the queued job was cancelled too

    async with session_factory() as db:
        statuses = (await db.execute(select(CrawlJob.status).where(CrawlJob.task_id == task["id"])
                                     .order_by(CrawlJob.id))).scalars().all()
        kept = (await db.execute(select(func.count()).select_from(FileSubmission)
                                 .where(FileSubmission.task_id == task["id"]))).scalar_one()
    assert statuses == ["cancelled", "cancelled"]
    assert kept == 1   # results received before the cancel stay
    assert (await get_task(client, seed, task["id"]))["status"] == "cancelled"


async def test_internal_targets_are_refused_at_submit(client, seed, stubs, monkeypatch):
    for url in ("http://127.0.0.1:8080/", "http://localhost/", "file:///etc/passwd",
                "http://169.254.169.254/latest/"):
        resp = await client.post(f"{V1}/crawl", headers=seed.headers("editor"),
                                 json={"project_id": seed.a.id, "urls": ["https://ok.example/", url]})
        assert resp.status_code == 422, url
        resp = await client.post(f"{V1}/scheduled-crawls", headers=seed.headers("editor"), json={
            "project_id": seed.a.id, "urls": [url], "frequency_seconds": 3600})
        assert resp.status_code == 422, url
    resp = await client.patch(f"{V1}/scheduled-crawls/{seed.a.schedule.id}",
                              headers=seed.headers("editor"), json={"urls": ["http://10.0.0.1/"]})
    assert resp.status_code == 422
    assert stubs.celery["run_crawl_task"].calls == []

    monkeypatch.setattr(settings, "CRAWLER_ALLOWED_INTERNAL_TARGETS", ["10.0.0.0/8"])
    await start_crawl(client, seed, ["http://10.0.0.1/"])


async def test_result_receipts_are_unique_per_job(session_factory, seed, client, agent_backend,
                                                  make_agent):
    """The database refuses a second receipt for the same result, as a last line of defence."""
    from sqlalchemy.exc import IntegrityError
    await start_crawl(client, seed, ["https://example.com/"])
    agent = await make_agent()
    job = await agent.claim_job()
    async with session_factory() as db:
        db.add_all([AgentResult(job_id=job["job_id"], result_key="k", outcome="processed"),
                    AgentResult(job_id=job["job_id"], result_key="k", outcome="processed")])
        with pytest.raises(IntegrityError):
            await db.flush()
