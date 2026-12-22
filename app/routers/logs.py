from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import or_, select
from typing import Annotated
from datetime import datetime
from app.database import get_db
from app.models.log_entry import LogEntry
from app.schemas.log import LogEntryResponse
from app.access import not_found, require_project, require_task, visible_project_ids
from app.auth import current_user, policy
from app.models.file_submission import FileSubmission
from app.models.task import Task
from app.models.user import User

router = APIRouter(prefix="/logs", tags=["logs"])


@router.get("", response_model=list[LogEntryResponse], dependencies=[policy("project:viewer")])
async def get_logs(
    level: Annotated[str | None, Query(description="DEBUG, INFO, WARNING, ERROR")] = None,
    task_id: Annotated[int | None, Query()] = None,
    submission_id: Annotated[int | None, Query()] = None,
    since: Annotated[datetime | None, Query()] = None,
    until: Annotated[datetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    """Log entries. Non-admins see only entries tied to a task or submission in a
    project they can see; entries with neither (system logs) are admin-only."""
    q = select(LogEntry).order_by(LogEntry.created_at.desc())

    if task_id is not None:
        await require_task(db, user, task_id, "viewer")
    if submission_id is not None:
        submission = await db.get(FileSubmission, submission_id)
        if submission is None:
            raise not_found("Submission")
        await require_project(db, user, submission.project_id, "viewer", what="Submission")

    visible = visible_project_ids(user)
    if visible is not None:
        task_project = select(Task.project_id).where(Task.id == LogEntry.task_id).scalar_subquery()
        submission_project = (select(FileSubmission.project_id)
                              .where(FileSubmission.id == LogEntry.submission_id).scalar_subquery())
        q = q.where(or_(task_project.in_(visible), submission_project.in_(visible)))

    if level:
        q = q.where(LogEntry.level == level.upper())
    if task_id is not None:
        q = q.where(LogEntry.task_id == task_id)
    if submission_id is not None:
        q = q.where(LogEntry.submission_id == submission_id)
    if since:
        q = q.where(LogEntry.created_at >= since)
    if until:
        q = q.where(LogEntry.created_at <= until)

    q = q.offset(offset).limit(limit)
    result = await db.execute(q)
    return result.scalars().all()
