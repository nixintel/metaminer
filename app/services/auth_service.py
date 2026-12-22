"""
Accounts, passwords and login sessions.

- Passwords are hashed with Argon2id (argon2-cffi defaults).
- A session token is 32 random bytes, given to the client once. Only its SHA-256
  is stored, so a database leak doesn't expose usable tokens. (A slow hash isn't
  needed: the token has 256 bits of entropy.)
- Failed logins are counted per account in Redis; see LoginThrottle.
"""
from __future__ import annotations

import hashlib
import secrets
from datetime import datetime, timedelta, timezone

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.project import Project
from app.models.user import ProjectMember, User, UserSession
from config import settings

_hasher = PasswordHasher()
# Verified against when the email is unknown, so a login takes the same time
# whether or not the account exists.
_DUMMY_HASH = _hasher.hash(secrets.token_urlsafe(16))


class PasswordPolicyError(ValueError):
    pass


def _now() -> datetime:
    return datetime.now(timezone.utc)


def normalise_email(email: str) -> str:
    return email.strip().lower()


def check_password_policy(password: str) -> None:
    if len(password) < settings.PASSWORD_MIN_LENGTH:
        raise PasswordPolicyError(
            f"Password must be at least {settings.PASSWORD_MIN_LENGTH} characters"
        )
    if len(password) > 1024:
        raise PasswordPolicyError("Password is too long")


def hash_password(password: str) -> str:
    check_password_policy(password)
    return _hasher.hash(password)


def verify_password(password_hash: str | None, password: str) -> bool:
    try:
        return _hasher.verify(password_hash or _DUMMY_HASH, password) and password_hash is not None
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


async def authenticate(db: AsyncSession, email: str, password: str) -> User | None:
    """The active user with these credentials, or None. Same cost either way."""
    user = (await db.execute(
        select(User).where(User.email == normalise_email(email))
    )).scalar_one_or_none()
    ok = verify_password(user.password_hash if user else None, password)
    if not (user and ok and user.is_active):
        return None
    if _hasher.check_needs_rehash(user.password_hash):
        user.password_hash = _hasher.hash(password)
    user.last_login_at = _now()
    return user


async def create_session(db: AsyncSession, user: User) -> tuple[str, UserSession]:
    """Start a session. Returns the raw token (shown to the client once) and the row."""
    token = secrets.token_urlsafe(32)
    row = UserSession(
        user_id=user.id,
        token_hash=hash_token(token),
        expires_at=_now() + timedelta(hours=settings.SESSION_TTL_HOURS),
    )
    db.add(row)
    await db.flush()
    return token, row


async def resolve_session(db: AsyncSession, token: str) -> tuple[User, UserSession] | None:
    """The user and session for a token, if the session is live and the user active."""
    row = (await db.execute(
        select(UserSession, User)
        .join(User, User.id == UserSession.user_id)
        .where(UserSession.token_hash == hash_token(token))
    )).first()
    if row is None:
        return None
    session, user = row
    if session.revoked_at is not None or session.expires_at <= _now() or not user.is_active:
        return None
    return user, session


async def revoke_session(db: AsyncSession, session: UserSession) -> None:
    session.revoked_at = _now()
    await db.flush()


async def revoke_all_sessions(db: AsyncSession, user_id: int) -> None:
    await db.execute(
        update(UserSession)
        .where(UserSession.user_id == user_id, UserSession.revoked_at.is_(None))
        .values(revoked_at=_now())
    )


async def create_user(db: AsyncSession, email: str, password: str | None, role: str = "user") -> User:
    user = User(
        email=normalise_email(email),
        password_hash=hash_password(password) if password is not None else None,
        role=role,
    )
    db.add(user)
    await db.flush()
    return user


async def claim_unowned_projects(db: AsyncSession, owner: User) -> int:
    """Make `owner` the owner of every project that has none (created before accounts)."""
    projects = (await db.execute(select(Project).where(Project.owner_id.is_(None)))).scalars().all()
    for project in projects:
        project.owner_id = owner.id
        db.add(ProjectMember(project_id=project.id, user_id=owner.id, role="owner"))
    await db.flush()
    return len(projects)


class LoginThrottle:
    """Counts failed logins per account in Redis and blocks after too many.

    The API only ever sees the GUI's address, so per-IP limits live in the GUI.
    """

    def __init__(self, redis_url: str | None = None):
        self._redis_url = redis_url or settings.REDIS_URL

    @staticmethod
    def _key(email: str) -> str:
        return "login_fail:" + hashlib.sha256(normalise_email(email).encode()).hexdigest()

    async def is_locked(self, email: str) -> bool:
        import redis.asyncio as aioredis
        async with aioredis.from_url(self._redis_url, decode_responses=True) as r:
            count = await r.get(self._key(email))
        return int(count or 0) >= settings.LOGIN_MAX_FAILURES

    async def record_failure(self, email: str) -> None:
        import redis.asyncio as aioredis
        async with aioredis.from_url(self._redis_url, decode_responses=True) as r:
            key = self._key(email)
            count = await r.incr(key)
            if count == 1:
                await r.expire(key, settings.LOGIN_LOCKOUT_MINUTES * 60)

    async def clear(self, email: str) -> None:
        import redis.asyncio as aioredis
        async with aioredis.from_url(self._redis_url, decode_responses=True) as r:
            await r.delete(self._key(email))
