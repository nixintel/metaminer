import json
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, or_

from app.database import get_db
from app.models.filter_criteria import FilterCriteria
from app.models.task import Task
from app.models.user import User
from app.access import not_found, require_filter_scope, require_project, restrict_filters_to_visible
from app.auth import current_user, policy
from app.schemas.filter_criteria import (
    FilterCriteriaCreate,
    FilterCriteriaUpdate,
    FilterCriteriaResponse,
    FilterBackfillRequest,
)
from app.services.filter_service import validate_filter, FilterValidationError

router = APIRouter(prefix="/filters", tags=["filters"])


async def _get_filter(db: AsyncSession, user: User, filter_id: int, minimum: str) -> FilterCriteria:
    flt = await db.get(FilterCriteria, filter_id)
    if not flt:
        raise not_found("Filter")
    await require_filter_scope(db, user, flt.project_id, minimum)
    return flt


@router.post("", response_model=FilterCriteriaResponse, status_code=201,
             dependencies=[policy("project:editor")])
async def create_filter(body: FilterCriteriaCreate, db: AsyncSession = Depends(get_db),
                        user: User = Depends(current_user)):
    """Project filters need the editor role; global filters (no project) are admin-only."""
    await require_filter_scope(db, user, body.project_id, "editor", what="Project")
    flt = FilterCriteria(
        name=body.name,
        filter_type=body.filter_type,
        value=body.value,  # already validated/normalized by the schema
        project_id=body.project_id,
        is_active=body.is_active,
    )
    db.add(flt)
    await db.flush()
    await db.refresh(flt)
    return FilterCriteriaResponse.model_validate(flt)


@router.get("", response_model=list[FilterCriteriaResponse], dependencies=[policy("project:viewer")])
async def list_filters(project_id: int | None = None, db: AsyncSession = Depends(get_db),
                       user: User = Depends(current_user)):
    q = select(FilterCriteria).order_by(FilterCriteria.created_at.desc())
    if project_id is not None:
        await require_project(db, user, project_id, "viewer")
        # That project's filters PLUS globals.
        q = q.where(or_(FilterCriteria.project_id == project_id, FilterCriteria.project_id.is_(None)))
    else:
        q = restrict_filters_to_visible(q, FilterCriteria.project_id, user)
    result = await db.execute(q)
    return [FilterCriteriaResponse.model_validate(f) for f in result.scalars().all()]


@router.get("/{filter_id}", response_model=FilterCriteriaResponse, dependencies=[policy("project:viewer")])
async def get_filter(filter_id: int, db: AsyncSession = Depends(get_db),
                     user: User = Depends(current_user)):
    flt = await _get_filter(db, user, filter_id, "viewer")
    return FilterCriteriaResponse.model_validate(flt)


@router.patch("/{filter_id}", response_model=FilterCriteriaResponse, dependencies=[policy("project:editor")])
async def update_filter(
    filter_id: int, body: FilterCriteriaUpdate, db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    flt = await _get_filter(db, user, filter_id, "editor")

    data = body.model_dump(exclude_unset=True)
    if "project_id" in data and data["project_id"] != flt.project_id:
        # Moving it: editor on the destination too (admin to make it global).
        await require_filter_scope(db, user, data["project_id"], "editor", what="Project")

    # Re-validate value against the effective type if either changed.
    if "value" in data or "filter_type" in data:
        eff_type = data.get("filter_type", flt.filter_type)
        eff_value = data.get("value", flt.value)
        try:
            data["value"] = validate_filter(eff_type, eff_value)
        except FilterValidationError as e:
            raise HTTPException(status_code=422, detail=str(e))

    for field, value in data.items():
        setattr(flt, field, value)

    await db.flush()
    await db.refresh(flt)
    return FilterCriteriaResponse.model_validate(flt)


@router.delete("/{filter_id}", status_code=204, dependencies=[policy("project:editor")])
async def delete_filter(filter_id: int, db: AsyncSession = Depends(get_db),
                        user: User = Depends(current_user)):
    flt = await _get_filter(db, user, filter_id, "editor")
    await db.delete(flt)


@router.post("/{filter_id}/backfill", status_code=202, dependencies=[policy("project:editor")])
async def backfill_filter(
    filter_id: int, body: FilterBackfillRequest, db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    """Apply this filter to already-ingested metadata. body.project_id = null means whole DB.

    Needs read access to the filter and the editor role on the project scanned.
    A whole-database scan is admin-only.
    """
    from app.workers.filter_tasks import run_filter_backfill

    flt = await _get_filter(db, user, filter_id, "viewer")

    # Effective scan scope: explicit request scope, else the filter's own project (None = whole DB).
    scope_project = body.project_id if body.project_id is not None else flt.project_id
    await require_project(db, user, scope_project, "editor")

    task = Task(
        project_id=scope_project,  # may be None for a whole-DB backfill of a global filter
        task_type="filter_backfill",
        created_by_user_id=user.id,
        config_json=json.dumps({"filter_id": filter_id, "scope_project_id": scope_project}),
    )
    db.add(task)
    await db.flush()
    await db.refresh(task)

    result = run_filter_backfill.delay(task.id, [filter_id], scope_project)
    task.celery_task_id = result.id
    await db.flush()
    return {"task_id": task.id, "celery_task_id": result.id, "scope_project_id": scope_project}
