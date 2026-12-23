import json
from datetime import datetime, timezone, timedelta
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from app.database import get_db
from app.models.scheduled_crawl import ScheduledCrawl
from app.models.user import User
from app.access import not_found, require_project, restrict_to_visible
from app.auth import current_user, policy
from app.services.crawl_dispatch import check_targets
from app.schemas.scheduled_crawl import (
    ScheduledCrawlCreate,
    ScheduledCrawlUpdate,
    ScheduledCrawlResponse,
)

router = APIRouter(prefix="/scheduled-crawls", tags=["scheduled-crawls"])


async def _get_schedule(db: AsyncSession, user: User, schedule_id: int, minimum: str) -> ScheduledCrawl:
    schedule = await db.get(ScheduledCrawl, schedule_id)
    if not schedule:
        raise not_found("Scheduled crawl")
    await require_project(db, user, schedule.project_id, minimum, what="Scheduled crawl")
    return schedule


@router.post("", response_model=ScheduledCrawlResponse, status_code=201,
             dependencies=[policy("project:editor")])
async def create_scheduled_crawl(
    body: ScheduledCrawlCreate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    await require_project(db, user, body.project_id, "editor")
    check_targets(body.urls)

    schedule = ScheduledCrawl(
        project_id=body.project_id,
        created_by_user_id=user.id,
        url=json.dumps(body.urls),
        frequency_seconds=body.frequency_seconds,
        depth_limit=body.depth_limit,
        allowed_file_types=json.dumps(body.allowed_file_types) if body.allowed_file_types else None,
        full_download=body.full_download,
        retain_files=body.retain_files,
        crawl_images=body.crawl_images,
        robotstxt_obey=body.robotstxt_obey,
        allow_cross_domain=body.allow_cross_domain,
        next_run_at=datetime.now(timezone.utc),
    )
    db.add(schedule)
    await db.flush()
    await db.refresh(schedule)
    return ScheduledCrawlResponse.model_validate(schedule)


@router.get("", response_model=list[ScheduledCrawlResponse], dependencies=[policy("project:viewer")])
async def list_scheduled_crawls(
    project_id: int | None = None,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    q = select(ScheduledCrawl).order_by(ScheduledCrawl.created_at.desc())
    if project_id is not None:
        await require_project(db, user, project_id, "viewer")
        q = q.where(ScheduledCrawl.project_id == project_id)
    else:
        q = restrict_to_visible(q, ScheduledCrawl.project_id, user)
    result = await db.execute(q)
    return [ScheduledCrawlResponse.model_validate(s) for s in result.scalars().all()]


@router.get("/{schedule_id}", response_model=ScheduledCrawlResponse, dependencies=[policy("project:viewer")])
async def get_scheduled_crawl(schedule_id: int, db: AsyncSession = Depends(get_db),
                              user: User = Depends(current_user)):
    schedule = await _get_schedule(db, user, schedule_id, "viewer")
    return ScheduledCrawlResponse.model_validate(schedule)


@router.patch("/{schedule_id}", response_model=ScheduledCrawlResponse, dependencies=[policy("project:editor")])
async def update_scheduled_crawl(
    schedule_id: int,
    body: ScheduledCrawlUpdate,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    schedule = await _get_schedule(db, user, schedule_id, "editor")
    if body.urls is not None:
        check_targets(body.urls)

    for field, value in body.model_dump(exclude_unset=True).items():
        if field == "urls":
            schedule.url = json.dumps(value)
        elif field == "allowed_file_types":
            schedule.allowed_file_types = json.dumps(value) if value is not None else None
        else:
            setattr(schedule, field, value)

    if body.frequency_seconds is not None:
        base = schedule.last_run_at or datetime.now(timezone.utc)
        schedule.next_run_at = base + timedelta(seconds=schedule.frequency_seconds)

    await db.flush()
    await db.refresh(schedule)
    return ScheduledCrawlResponse.model_validate(schedule)


@router.delete("/{schedule_id}", status_code=204, dependencies=[policy("project:editor")])
async def delete_scheduled_crawl(schedule_id: int, db: AsyncSession = Depends(get_db),
                                 user: User = Depends(current_user)):
    schedule = await _get_schedule(db, user, schedule_id, "editor")
    await db.delete(schedule)
