"""
Project access checks.

Roles, from least to most: viewer < editor < owner. Admins can do everything.

Rules:
  - A project the user isn't a member of is reported as missing (404), so its
    existence isn't revealed. A role that's too low on a visible project is 403.
  - Records that belong to no project (whole-database backfill tasks, logs with
    no task or submission, projects created before accounts existed) are visible
    to admins only.
  - Lists and searches are restricted in SQL with visible_project_ids().
"""
from __future__ import annotations

from fastapi import HTTPException
from sqlalchemy import Select, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.file_submission import FileSubmission
from app.models.metadata_record import MetadataRecord
from app.models.project import Project
from app.models.task import Task
from app.models.user import ProjectMember, User

ROLE_RANK = {"viewer": 1, "editor": 2, "owner": 3}


def not_found(what: str) -> HTTPException:
    return HTTPException(status_code=404, detail=f"{what} not found")


def visible_project_ids(user: User) -> Select | None:
    """Subquery of project ids the user can see, or None for admins (everything)."""
    if user.is_admin:
        return None
    return select(ProjectMember.project_id).where(ProjectMember.user_id == user.id)


def restrict_to_visible(stmt: Select, project_column, user: User) -> Select:
    """Add a WHERE so `stmt` only returns rows in projects the user can see."""
    visible = visible_project_ids(user)
    if visible is None:
        return stmt
    return stmt.where(project_column.in_(visible))


async def project_role(db: AsyncSession, user: User, project_id: int) -> str | None:
    """'admin', the user's membership role, or None."""
    if user.is_admin:
        return "admin"
    return (await db.execute(
        select(ProjectMember.role).where(
            ProjectMember.project_id == project_id, ProjectMember.user_id == user.id)
    )).scalar_one_or_none()


def has_role(role: str | None, minimum: str) -> bool:
    if role == "admin":
        return True
    return role is not None and ROLE_RANK[role] >= ROLE_RANK[minimum]


async def require_project(db: AsyncSession, user: User, project_id: int | None,
                          minimum: str = "viewer", what: str = "Project") -> Project | None:
    """The project, if the user has at least `minimum` on it.

    project_id None means "no project": admins only. Raises 404 if the project
    doesn't exist or the user can't see it, 403 if their role is too low.
    """
    if project_id is None:
        if user.is_admin:
            return None
        raise not_found(what)
    project = await db.get(Project, project_id)
    if project is None:
        raise not_found(what)
    role = await project_role(db, user, project_id)
    if role is None:
        raise not_found(what)
    if not has_role(role, minimum):
        raise HTTPException(status_code=403, detail=f"Requires the {minimum} role on this project")
    return project


async def require_task(db: AsyncSession, user: User, task_id: int, minimum: str = "viewer") -> Task:
    task = await db.get(Task, task_id)
    if task is None:
        raise not_found("Task")
    await require_project(db, user, task.project_id, minimum, what="Task")
    return task


async def metadata_project_and_creator(db: AsyncSession, metadata_id: int) -> tuple[int, int | None] | None:
    """(project_id, created_by_user_id of the task that obtained it) for a record."""
    row = (await db.execute(
        select(FileSubmission.project_id, Task.created_by_user_id)
        .select_from(MetadataRecord)
        .join(FileSubmission, MetadataRecord.submission_id == FileSubmission.id)
        .outerjoin(Task, FileSubmission.task_id == Task.id)
        .where(MetadataRecord.id == metadata_id)
    )).first()
    return (row[0], row[1]) if row else None


async def require_metadata(db: AsyncSession, user: User, metadata_id: int,
                           minimum: str = "viewer") -> tuple[int, int | None]:
    found = await metadata_project_and_creator(db, metadata_id)
    if found is None:
        raise not_found(f"Metadata record {metadata_id}")
    await require_project(db, user, found[0], minimum, what=f"Metadata record {metadata_id}")
    return found


async def can_delete_metadata(db: AsyncSession, user: User, metadata_id: int) -> bool | None:
    """True/False whether the user may delete this record; None if they can't see it.

    Owners and admins may delete anything in the project. Editors may delete only
    records obtained by tasks they started.
    """
    found = await metadata_project_and_creator(db, metadata_id)
    if found is None:
        return None
    project_id, creator = found
    role = await project_role(db, user, project_id)
    if role is None:
        return None
    if has_role(role, "owner"):
        return True
    return role == "editor" and creator is not None and creator == user.id


async def require_filter_scope(db: AsyncSession, user: User, project_id: int | None,
                               minimum: str, what: str = "Filter") -> None:
    """Access to a filter or filter group, by its scope.

    Global (project_id None): every logged-in user can read; only admins can change
    (403 for others, since they can see it). Project-scoped: the project's roles.
    """
    if project_id is None:
        if minimum != "viewer" and not user.is_admin:
            raise HTTPException(status_code=403, detail="Only admins can change global filters")
        return
    await require_project(db, user, project_id, minimum, what=what)


def restrict_filters_to_visible(stmt: Select, project_column, user: User) -> Select:
    """Globals plus filters in projects the user can see."""
    visible = visible_project_ids(user)
    if visible is None:
        return stmt
    from sqlalchemy import or_
    return stmt.where(or_(project_column.is_(None), project_column.in_(visible)))
