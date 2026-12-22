from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.access import project_role, require_project
from app.auth import current_user, policy
from app.database import get_db
from app.models.project import Project
from app.models.user import ProjectMember, User
from app.schemas.auth import MemberAdd, MemberResponse, MemberUpdate, OwnershipTransfer
from app.schemas.project import ProjectCreate, ProjectUpdate, ProjectResponse
from app.services.auth_service import normalise_email

router = APIRouter(prefix="/projects", tags=["projects"])

_DUPLICATE_NAME = "You already own a project with that name"


def _response(project: Project, role: str | None) -> ProjectResponse:
    out = ProjectResponse.model_validate(project)
    out.my_role = role
    return out


async def _flush_or_conflict(db: AsyncSession, detail: str):
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail=detail)


@router.post("", response_model=ProjectResponse, status_code=201, dependencies=[policy("authenticated")])
async def create_project(body: ProjectCreate, db: AsyncSession = Depends(get_db),
                         user: User = Depends(current_user)):
    project = Project(name=body.name, description=body.description, owner_id=user.id)
    db.add(project)
    await _flush_or_conflict(db, _DUPLICATE_NAME)
    db.add(ProjectMember(project_id=project.id, user_id=user.id, role="owner"))
    await db.flush()
    await db.refresh(project)
    return _response(project, "owner")


@router.get("", response_model=list[ProjectResponse], dependencies=[policy("authenticated")])
async def list_projects(db: AsyncSession = Depends(get_db), user: User = Depends(current_user)):
    """Projects the user is a member of (all projects for admins)."""
    if user.is_admin:
        rows = await db.execute(
            select(Project, ProjectMember.role)
            .outerjoin(ProjectMember, (ProjectMember.project_id == Project.id)
                       & (ProjectMember.user_id == user.id))
            .order_by(Project.created_at.desc()))
        return [_response(p, role or "admin") for p, role in rows.all()]
    rows = await db.execute(
        select(Project, ProjectMember.role)
        .join(ProjectMember, ProjectMember.project_id == Project.id)
        .where(ProjectMember.user_id == user.id)
        .order_by(Project.created_at.desc()))
    return [_response(p, role) for p, role in rows.all()]


@router.get("/{project_id}", response_model=ProjectResponse, dependencies=[policy("project:viewer")])
async def get_project(project_id: int, db: AsyncSession = Depends(get_db),
                      user: User = Depends(current_user)):
    project = await require_project(db, user, project_id, "viewer")
    return _response(project, await _role_label(db, user, project_id))


async def _role_label(db: AsyncSession, user: User, project_id: int) -> str | None:
    if user.is_admin:
        member = await db.get(ProjectMember, (project_id, user.id))
        return member.role if member else "admin"
    return await project_role(db, user, project_id)


@router.patch("/{project_id}", response_model=ProjectResponse, dependencies=[policy("project:owner")])
async def update_project(project_id: int, body: ProjectUpdate, db: AsyncSession = Depends(get_db),
                         user: User = Depends(current_user)):
    project = await require_project(db, user, project_id, "owner")
    if body.name is not None:
        project.name = body.name
    if body.description is not None:
        project.description = body.description
    await _flush_or_conflict(db, "The owner already has a project with that name")
    await db.refresh(project)
    return _response(project, await _role_label(db, user, project_id))


@router.delete("/{project_id}", status_code=204, dependencies=[policy("project:owner")])
async def delete_project(project_id: int, db: AsyncSession = Depends(get_db),
                         user: User = Depends(current_user)):
    project = await require_project(db, user, project_id, "owner")
    await db.delete(project)


# --- members -------------------------------------------------------------------

@router.get("/{project_id}/members", response_model=list[MemberResponse],
            dependencies=[policy("project:viewer")])
async def list_members(project_id: int, db: AsyncSession = Depends(get_db),
                       user: User = Depends(current_user)):
    await require_project(db, user, project_id, "viewer")
    rows = await db.execute(
        select(ProjectMember, User.email)
        .join(User, User.id == ProjectMember.user_id)
        .where(ProjectMember.project_id == project_id)
        .order_by(User.email))
    return [MemberResponse(user_id=m.user_id, email=email, role=m.role, created_at=m.created_at)
            for m, email in rows.all()]


@router.post("/{project_id}/members", response_model=MemberResponse, status_code=201,
             dependencies=[policy("project:owner")])
async def add_member(project_id: int, body: MemberAdd, db: AsyncSession = Depends(get_db),
                     user: User = Depends(current_user)):
    await require_project(db, user, project_id, "owner")
    target = (await db.execute(
        select(User).where(User.email == normalise_email(body.email), User.is_active.is_(True))
    )).scalar_one_or_none()
    if target is None:
        raise HTTPException(status_code=404, detail="No active user with that email")
    if await db.get(ProjectMember, (project_id, target.id)):
        raise HTTPException(status_code=409, detail="Already a member")
    member = ProjectMember(project_id=project_id, user_id=target.id, role=body.role)
    db.add(member)
    await db.flush()
    await db.refresh(member)
    return MemberResponse(user_id=target.id, email=target.email, role=member.role,
                          created_at=member.created_at)


async def _non_owner_member(db: AsyncSession, project_id: int, user_id: int) -> ProjectMember:
    member = await db.get(ProjectMember, (project_id, user_id))
    if member is None:
        raise HTTPException(status_code=404, detail="Member not found")
    if member.role == "owner":
        raise HTTPException(status_code=409,
                            detail="The owner can't be changed here; transfer ownership instead")
    return member


@router.patch("/{project_id}/members/{user_id}", response_model=MemberResponse,
              dependencies=[policy("project:owner")])
async def update_member(project_id: int, user_id: int, body: MemberUpdate,
                        db: AsyncSession = Depends(get_db), user: User = Depends(current_user)):
    await require_project(db, user, project_id, "owner")
    member = await _non_owner_member(db, project_id, user_id)
    member.role = body.role
    await db.flush()
    target = await db.get(User, user_id)
    return MemberResponse(user_id=user_id, email=target.email, role=member.role,
                          created_at=member.created_at)


@router.delete("/{project_id}/members/{user_id}", status_code=204,
               dependencies=[policy("project:owner")])
async def remove_member(project_id: int, user_id: int, db: AsyncSession = Depends(get_db),
                        user: User = Depends(current_user)):
    await require_project(db, user, project_id, "owner")
    member = await _non_owner_member(db, project_id, user_id)
    await db.delete(member)


@router.post("/{project_id}/transfer", response_model=ProjectResponse,
             dependencies=[policy("project:owner")])
async def transfer_ownership(project_id: int, body: OwnershipTransfer,
                             db: AsyncSession = Depends(get_db), user: User = Depends(current_user)):
    """Make another member the owner. The previous owner stays on as an editor."""
    project = await require_project(db, user, project_id, "owner")
    new_owner = await db.get(ProjectMember, (project_id, body.user_id))
    if new_owner is None:
        raise HTTPException(status_code=404, detail="The new owner must already be a member")
    if new_owner.role == "owner":
        return _response(project, await _role_label(db, user, project_id))
    old_owner = (await db.execute(select(ProjectMember).where(
        ProjectMember.project_id == project_id, ProjectMember.role == "owner"))).scalar_one_or_none()
    if old_owner is not None:
        old_owner.role = "editor"
        await db.flush()  # free the single-owner slot first
    new_owner.role = "owner"
    project.owner_id = body.user_id
    await _flush_or_conflict(db, "The new owner already has a project with that name")
    await db.refresh(project)
    return _response(project, await _role_label(db, user, project_id))
