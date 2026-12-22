"""User management. Admins only; there is no public sign-up."""
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import current_user, policy
from app.database import get_db
from app.models.user import User
from app.schemas.auth import UserCreate, UserResponse, UserUpdate
from app.services import auth_service

router = APIRouter(prefix="/users", tags=["users"])


async def _active_admin_count(db: AsyncSession) -> int:
    return (await db.execute(
        select(func.count()).select_from(User).where(User.role == "admin", User.is_active.is_(True))
    )).scalar_one()


@router.get("", response_model=list[UserResponse], dependencies=[policy("admin")])
async def list_users(db: AsyncSession = Depends(get_db)):
    return (await db.execute(select(User).order_by(User.email))).scalars().all()


@router.post("", response_model=UserResponse, status_code=201, dependencies=[policy("admin")])
async def create_user(body: UserCreate, db: AsyncSession = Depends(get_db)):
    email = auth_service.normalise_email(body.email)
    if "@" not in email:
        raise HTTPException(status_code=422, detail="Not an email address")
    if (await db.execute(select(User).where(User.email == email))).scalar_one_or_none():
        raise HTTPException(status_code=409, detail="A user with that email already exists")
    try:
        return await auth_service.create_user(db, email, body.password, role=body.role)
    except auth_service.PasswordPolicyError as e:
        raise HTTPException(status_code=422, detail=str(e))


@router.get("/{user_id}", response_model=UserResponse, dependencies=[policy("admin")])
async def get_user(user_id: int, db: AsyncSession = Depends(get_db)):
    user = await db.get(User, user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")
    return user


@router.patch("/{user_id}", response_model=UserResponse, dependencies=[policy("admin")])
async def update_user(user_id: int, body: UserUpdate, db: AsyncSession = Depends(get_db),
                      me: User = Depends(current_user)):
    user = await db.get(User, user_id)
    if user is None:
        raise HTTPException(status_code=404, detail="User not found")

    losing_admin = user.is_admin and user.is_active and (
        body.role == "user" or body.is_active is False)
    if losing_admin and await _active_admin_count(db) <= 1:
        raise HTTPException(status_code=409, detail="Can't remove the last active admin")

    if body.role is not None:
        user.role = body.role
    if body.password is not None:
        try:
            user.password_hash = auth_service.hash_password(body.password)
        except auth_service.PasswordPolicyError as e:
            raise HTTPException(status_code=422, detail=str(e))
    if body.is_active is not None:
        user.is_active = body.is_active
    if body.is_active is False or body.password is not None:
        # A deactivated user, or one whose password was reset, is signed out.
        await auth_service.revoke_all_sessions(db, user.id)
    await db.flush()
    return user
