"""
Authentication and route policies for the API.

Every API router is mounted under a parent router that depends on current_user
(see app/main.py), so a new route requires login by default. Only routes on the
public routers (health, login) skip it.

Each route also declares its access policy with `dependencies=[policy("...")]`.
The policy is checked here where it can be ("admin"); project-level policies are
enforced in the handler with app.access, because the project comes from the
path, the body or a looked-up record. tests/api/test_route_policies.py checks
that every route declares a policy and behaves as it says.

Policies:
  public          no login (health, login)
  authenticated   any logged-in user
  admin           admins only (403 for other users)
  project:viewer  read access to the route's project
  project:editor  write access to the route's project
  project:owner   owner of the route's project
  agent           a crawl agent's token (/agent/v1 only; user sessions get 401)
  agent:enrolment a single-use enrolment token (POST /agent/v1/register)
"""
from __future__ import annotations

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models.user import User
from app.services.auth_service import resolve_session

POLICIES = ("public", "authenticated", "admin", "project:viewer", "project:editor", "project:owner",
            "agent", "agent:enrolment")

_bearer = HTTPBearer(auto_error=False, description="Session token from POST /auth/login")


async def current_user(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
    db: AsyncSession = Depends(get_db),
) -> User:
    """The logged-in user, from the Authorization: Bearer session token. 401 otherwise."""
    if creds is None or creds.scheme.lower() != "bearer" or not creds.credentials:
        raise HTTPException(status_code=401, detail="Not logged in",
                            headers={"WWW-Authenticate": "Bearer"})
    resolved = await resolve_session(db, creds.credentials)
    if resolved is None:
        raise HTTPException(status_code=401, detail="Session expired or invalid",
                            headers={"WWW-Authenticate": "Bearer"})
    user, session = resolved
    request.state.user = user
    request.state.session = session
    return user


async def current_agent(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
    db: AsyncSession = Depends(get_db),
):
    """The crawl agent, from its Authorization: Bearer agent token. 401 otherwise."""
    from app.services.agent_service import resolve_agent

    agent = None
    if creds is not None and creds.scheme.lower() == "bearer" and creds.credentials:
        agent = await resolve_agent(db, creds.credentials)
    if agent is None:
        raise HTTPException(status_code=401, detail="Not a valid agent token",
                            headers={"WWW-Authenticate": "Bearer"})
    request.state.agent = agent
    return agent


async def current_enrolment(
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
    db: AsyncSession = Depends(get_db),
):
    """The unused, unexpired enrolment for the Bearer enrolment token. 401 otherwise."""
    from app.services.agent_service import resolve_enrolment

    enrolment = None
    if creds is not None and creds.scheme.lower() == "bearer" and creds.credentials:
        enrolment = await resolve_enrolment(db, creds.credentials)
    if enrolment is None:
        raise HTTPException(status_code=401, detail="Enrolment token invalid, used or expired",
                            headers={"WWW-Authenticate": "Bearer"})
    return enrolment


async def require_admin(user: User = Depends(current_user)) -> User:
    if not user.is_admin:
        raise HTTPException(status_code=403, detail="Admins only")
    return user


def policy(name: str):
    """Declare a route's access policy. Enforces 'admin'; others are checked in the handler."""
    if name not in POLICIES:
        raise ValueError(f"unknown policy {name!r}")

    if name == "admin":
        async def _policy(user: User = Depends(require_admin)) -> None:
            return None
    elif name == "public":
        async def _policy() -> None:
            return None
    elif name == "agent":
        async def _policy(agent=Depends(current_agent)) -> None:
            return None
    elif name == "agent:enrolment":
        async def _policy(enrolment=Depends(current_enrolment)) -> None:
            return None
    else:
        async def _policy(user: User = Depends(current_user)) -> None:
            return None

    _policy.metaminer_policy = name  # read by the route-policy test
    return Depends(_policy)
