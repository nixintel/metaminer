"""
Start a crawl task on the backend CRAWL_BACKEND names. Manual and scheduled crawls
both come through here, so they always switch together.

  celery: one run_crawl_task on the worker-crawl queue, as before.
  agent:  one crawl_jobs row per start URL, for crawl agents to claim.
"""
from __future__ import annotations

import json

from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.crawler.netguard import BlockedTarget, check_url, parse_allowlist
from app.models.task import Task
from app.services import agent_service
from config import settings

OPTION_KEYS = ("depth_limit", "allowed_file_types", "full_download", "retain_files",
               "deduplicate", "robotstxt_obey", "crawl_images", "allow_cross_domain")
# Options that are on or off; left out, they take these. The rest may be None
# ("use the setting").
OPTION_DEFAULTS = {"full_download": False, "retain_files": False, "deduplicate": True}


def check_targets(urls: list[str]) -> None:
    """Refuse URLs the crawler must not reach. No DNS lookups (see app/crawler/netguard.py)."""
    allow = parse_allowlist(settings.CRAWLER_ALLOWED_INTERNAL_TARGETS)
    for url in urls:
        try:
            check_url(url, allow)
        except BlockedTarget as e:
            raise HTTPException(status_code=422, detail=f"Can't crawl {url}: {e}") from None


async def dispatch_crawl(db: AsyncSession, *, project_id: int, created_by_user_id: int | None,
                         urls: list[str], options: dict, extra_config: dict | None = None) -> Task:
    """Create the crawl task and hand it to the backend. Flushes; the caller commits."""
    options = {k: options.get(k) for k in OPTION_KEYS}
    for key, default in OPTION_DEFAULTS.items():
        if options[key] is None:
            options[key] = default
    backend = settings.CRAWL_BACKEND
    task = Task(
        project_id=project_id,
        task_type="crawl",
        created_by_user_id=created_by_user_id,
        config_json=json.dumps({"urls": urls, **options, "backend": backend, **(extra_config or {})}),
    )
    db.add(task)
    await db.flush()

    if backend == "agent":
        agent_service.add_jobs(db, task, urls, options)
        await db.flush()
        return task

    from app.workers.crawl_tasks import run_crawl_task
    celery_result = run_crawl_task.delay(
        task.id, project_id, urls,
        options["depth_limit"], options["allowed_file_types"], options["full_download"],
        options["retain_files"], options["deduplicate"], options["robotstxt_obey"],
        options["crawl_images"], options["allow_cross_domain"],
    )
    task.celery_task_id = celery_result.id
    await db.flush()
    return task
