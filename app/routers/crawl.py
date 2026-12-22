from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from app.database import get_db
from app.schemas.crawl import CrawlSubmit
from app.schemas.task import TaskResponse
from app.models.task import Task
from app.models.user import User
from app.access import require_project
from app.auth import current_user, policy
import json

router = APIRouter(prefix="/crawl", tags=["crawl"])


@router.post("", response_model=TaskResponse, status_code=202, dependencies=[policy("project:editor")])
async def submit_crawl(body: CrawlSubmit, db: AsyncSession = Depends(get_db),
                       user: User = Depends(current_user)):
    from app.workers.crawl_tasks import run_crawl_task

    await require_project(db, user, body.project_id, "editor")

    task = Task(
        project_id=body.project_id,
        task_type="crawl",
        created_by_user_id=user.id,
        config_json=json.dumps({
            "urls": body.urls,
            "depth_limit": body.depth_limit,
            "allowed_file_types": body.allowed_file_types,
            "full_download": body.full_download,
            "retain_files": body.retain_files,
            "deduplicate": body.deduplicate,
            "robotstxt_obey": body.robotstxt_obey,
            "crawl_images": body.crawl_images,
            "allow_cross_domain": body.allow_cross_domain,
        }),
    )
    db.add(task)
    await db.flush()
    await db.refresh(task)

    celery_result = run_crawl_task.delay(
        task.id,
        body.project_id,
        body.urls,
        body.depth_limit,
        body.allowed_file_types,
        body.full_download,
        body.retain_files,
        body.deduplicate,
        body.robotstxt_obey,
        body.crawl_images,
        body.allow_cross_domain,
    )
    task.celery_task_id = celery_result.id
    await db.flush()

    return task
