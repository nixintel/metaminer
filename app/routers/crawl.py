from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession
from app.database import get_db
from app.schemas.crawl import CrawlSubmit
from app.schemas.task import TaskResponse
from app.models.user import User
from app.access import require_project
from app.auth import current_user, policy
from app.services.crawl_dispatch import check_targets, dispatch_crawl

router = APIRouter(prefix="/crawl", tags=["crawl"])


@router.post("", response_model=TaskResponse, status_code=202, dependencies=[policy("project:editor")])
async def submit_crawl(body: CrawlSubmit, db: AsyncSession = Depends(get_db),
                       user: User = Depends(current_user)):
    await require_project(db, user, body.project_id, "editor")
    check_targets(body.urls)
    task = await dispatch_crawl(
        db, project_id=body.project_id, created_by_user_id=user.id, urls=body.urls,
        options=body.model_dump(exclude={"project_id", "urls"}),
    )
    await db.refresh(task)
    return task
