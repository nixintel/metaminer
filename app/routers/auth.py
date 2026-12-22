"""Login, logout and the current user. POST /auth/login is the only public route here."""
from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import current_user, policy
from app.database import get_db
from app.models.user import User
from app.schemas.auth import LoginRequest, LoginResponse, PasswordChange, UserResponse
from app.services import auth_service

# Public: no router-level login requirement (mounted separately in app/main.py).
public_router = APIRouter(prefix="/auth", tags=["auth"])
# Requires login (mounted under the protected API router).
router = APIRouter(prefix="/auth", tags=["auth"])


def get_login_throttle() -> auth_service.LoginThrottle:
    """Overridable in tests."""
    return auth_service.LoginThrottle()


@public_router.post("/login", response_model=LoginResponse, dependencies=[policy("public")])
async def login(
    body: LoginRequest,
    db: AsyncSession = Depends(get_db),
    throttle: auth_service.LoginThrottle = Depends(get_login_throttle),
):
    if await throttle.is_locked(body.email):
        raise HTTPException(status_code=429, detail="Too many failed logins; try again later")
    user = await auth_service.authenticate(db, body.email, body.password)
    if user is None:
        await throttle.record_failure(body.email)
        raise HTTPException(status_code=401, detail="Incorrect email or password")
    await throttle.clear(body.email)
    token, session = await auth_service.create_session(db, user)
    return LoginResponse(token=token, expires_at=session.expires_at,
                         user=UserResponse.model_validate(user))


@router.post("/logout", status_code=204, dependencies=[policy("authenticated")])
async def logout(request: Request, db: AsyncSession = Depends(get_db),
                 user: User = Depends(current_user)):
    await auth_service.revoke_session(db, request.state.session)


@router.get("/me", response_model=UserResponse, dependencies=[policy("authenticated")])
async def me(user: User = Depends(current_user)):
    return user


@router.post("/password", status_code=204, dependencies=[policy("authenticated")])
async def change_password(body: PasswordChange, request: Request,
                          db: AsyncSession = Depends(get_db),
                          user: User = Depends(current_user)):
    if not auth_service.verify_password(user.password_hash, body.current_password):
        raise HTTPException(status_code=400, detail="Current password is incorrect")
    try:
        user.password_hash = auth_service.hash_password(body.new_password)
    except auth_service.PasswordPolicyError as e:
        raise HTTPException(status_code=422, detail=str(e))
    # Sign out everywhere else; keep this session.
    await auth_service.revoke_all_sessions(db, user.id)
    request.state.session.revoked_at = None
    await db.flush()
