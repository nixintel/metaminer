from fastapi import APIRouter, Depends, Query, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Annotated
from datetime import datetime
from app.database import get_db
from app.services.query_service import (
    query_metadata,
    query_metadata_tree,
    get_metadata_by_id,
    set_metadata_interesting,
    delete_metadata_record,
)
from app.schemas.metadata import QueryRequest, MetadataRecordUpdate, MetadataBulkDelete
from app.access import (
    can_delete_metadata, require_metadata, require_project, require_task, visible_project_ids,
)
from app.auth import current_user, policy
from app.models.user import User

router = APIRouter(prefix="/metadata", tags=["metadata"])


@router.get("", dependencies=[policy("project:viewer")])
async def search_metadata(
    project_id: Annotated[int | None, Query()] = None,
    task_id: Annotated[int | None, Query()] = None,
    file_type: Annotated[str | None, Query()] = None,
    file_type__in: Annotated[str | None, Query(description="Comma-separated list, e.g. PDF,DOCX")] = None,
    author: Annotated[str | None, Query()] = None,
    title: Annotated[str | None, Query()] = None,
    creator_tool: Annotated[str | None, Query()] = None,
    producer: Annotated[str | None, Query()] = None,
    mime_type: Annotated[str | None, Query()] = None,
    pdf_variant: Annotated[str | None, Query(description="original or rollback")] = None,
    submission_mode: Annotated[str | None, Query(description="manual, crawl, or telegram")] = None,
    interesting: Annotated[bool | None, Query(description="If true, only entries marked Interesting")] = None,
    matched_filter_id: Annotated[int | None, Query(description="Only entries that matched this filter id")] = None,
    matched_group_id: Annotated[int | None, Query(description="Only entries that matched any member of this filter group id")] = None,
    source_url__contains: Annotated[str | None, Query()] = None,
    extracted_after: Annotated[datetime | None, Query()] = None,
    extracted_before: Annotated[datetime | None, Query()] = None,
    q: Annotated[str | None, Query(description="Full-text search across author, title, creator_tool, producer, file_name")] = None,
    raw_contains: Annotated[str | None, Query(description="Search inside raw exiftool JSON")] = None,
    sort_by: Annotated[str, Query()] = "extracted_at",
    order: Annotated[str, Query(description="asc or desc")] = "desc",
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    if project_id is not None:
        await require_project(db, user, project_id, "viewer")
    if task_id is not None:
        await require_task(db, user, task_id, "viewer")
    params = dict(
        project_id=project_id,
        task_id=task_id,
        file_type=file_type,
        file_type__in=file_type__in,
        author=author,
        title=title,
        creator_tool=creator_tool,
        producer=producer,
        mime_type=mime_type,
        pdf_variant=pdf_variant,
        submission_mode=submission_mode,
        interesting=interesting,
        matched_filter_id=matched_filter_id,
        matched_group_id=matched_group_id,
        source_url__contains=source_url__contains,
        extracted_after=extracted_after,
        extracted_before=extracted_before,
        q=q,
        raw_contains=raw_contains,
        sort_by=sort_by,
        order=order,
        limit=limit,
        offset=offset,
    )
    return await query_metadata(db, params, visible_projects=visible_project_ids(user))


@router.post("/query", dependencies=[policy("project:viewer")])
async def query_metadata_post(request: QueryRequest, db: AsyncSession = Depends(get_db),
                              user: User = Depends(current_user)):
    return await query_metadata_tree(db, request.model_dump(),
                                     visible_projects=visible_project_ids(user))


@router.post("/bulk-delete", dependencies=[policy("project:editor")])
async def bulk_delete_metadata(body: MetadataBulkDelete, db: AsyncSession = Depends(get_db),
                               user: User = Depends(current_user)):
    """Delete several metadata records at once.

    All or nothing: if any record is missing or not visible, nothing is deleted and
    the response is 404; if the user may not delete one of them, it's 403.
    Editors may delete only records obtained by tasks they started.
    """
    ids = list(dict.fromkeys(body.ids))
    decisions = {mid: await can_delete_metadata(db, user, mid) for mid in ids}
    missing = [mid for mid, ok in decisions.items() if ok is None]
    if missing:
        raise HTTPException(status_code=404, detail=f"Metadata records not found: {missing}")
    forbidden = [mid for mid, ok in decisions.items() if not ok]
    if forbidden:
        raise HTTPException(status_code=403,
                            detail=f"You can only delete metadata from your own tasks: {forbidden}")
    deleted = 0
    for mid in ids:
        if await delete_metadata_record(db, mid):
            deleted += 1
    return {"requested": len(body.ids), "deleted": deleted}


@router.get("/{metadata_id}", dependencies=[policy("project:viewer")])
async def get_metadata(metadata_id: int, db: AsyncSession = Depends(get_db),
                       user: User = Depends(current_user)):
    await require_metadata(db, user, metadata_id, "viewer")
    record = await get_metadata_by_id(db, metadata_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Metadata record {metadata_id} not found")
    return record


@router.delete("/{metadata_id}", status_code=204, dependencies=[policy("project:editor")])
async def delete_metadata(metadata_id: int, db: AsyncSession = Depends(get_db),
                          user: User = Depends(current_user)):
    allowed = await can_delete_metadata(db, user, metadata_id)
    if allowed is None:
        raise HTTPException(status_code=404, detail=f"Metadata record {metadata_id} not found")
    if not allowed:
        raise HTTPException(status_code=403, detail="You can only delete metadata from your own tasks")
    await delete_metadata_record(db, metadata_id)


@router.patch("/{metadata_id}", dependencies=[policy("project:editor")])
async def update_metadata(
    metadata_id: int, body: MetadataRecordUpdate, db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    await require_metadata(db, user, metadata_id, "editor")
    data = body.model_dump(exclude_unset=True)
    if "interesting" in data:
        record = await set_metadata_interesting(db, metadata_id, data["interesting"])
    else:
        record = await get_metadata_by_id(db, metadata_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Metadata record {metadata_id} not found")
    return record
