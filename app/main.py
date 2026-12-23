import asyncio
from contextlib import asynccontextmanager
from fastapi import APIRouter, Depends, FastAPI, Request
from fastapi.responses import JSONResponse
import logging

from config import settings
from app.utils.logging_config import configure_logging, drain_log_queue
from app.auth import current_user
from app.database import AsyncSessionLocal, get_db
from app.services import runtime_settings
from app.routers import (
    auth, health, projects, submissions, crawl, tasks, metadata, logs, scheduled_crawls,
    telegram, filters, filter_groups, users, admin_settings, agent_api,
)
import app.models.registry  # noqa: F401  (load every model so relationships resolve)


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        async with AsyncSessionLocal() as db:
            await runtime_settings.maybe_refresh(db)  # panel values, before logging starts
    except Exception as e:
        logging.getLogger("metaminer").warning("Settings panel values not loaded: %s", e)
    configure_logging()
    # Migrations are a separate deploy step: `python -m app.cli db upgrade`.
    # Ensure temp, retained, and telegram session dirs exist
    settings.TEMP_DIR.mkdir(parents=True, exist_ok=True)
    settings.RETAINED_FILES_DIR.mkdir(parents=True, exist_ok=True)
    settings.TELEGRAM_SESSION_PATH.parent.mkdir(parents=True, exist_ok=True)
    logging.getLogger("metaminer").info("Metaminer API started")
    drain_task = asyncio.create_task(drain_log_queue())
    yield
    logging.getLogger("metaminer").info("Metaminer API shutting down")
    drain_task.cancel()
    await asyncio.gather(drain_task, return_exceptions=True)


# API docs expose every route and schema, and sit outside the routers (so the
# login requirement doesn't cover them): only serve them in debug mode.
app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    docs_url=settings.DOCS_URL if settings.DEBUG else None,
    redoc_url=settings.REDOC_URL if settings.DEBUG else None,
    openapi_url="/openapi.json" if settings.DEBUG else None,
    lifespan=lifespan,
)

# Public routes: the healthcheck (root level, not under /api/v1) and login.
async def refresh_settings(db=Depends(get_db)):
    """Pick up settings changed in the admin panel (checks at most every few seconds)."""
    await runtime_settings.maybe_refresh(db)


app.include_router(health.router)
app.include_router(auth.public_router, prefix=settings.API_PREFIX,
                   dependencies=[Depends(refresh_settings)])

# Everything else requires login. Routers are mounted under this parent, so any
# new route is protected by default.
api = APIRouter(prefix=settings.API_PREFIX,
                dependencies=[Depends(refresh_settings), Depends(current_user)])
for module in (auth, users, admin_settings, projects, submissions, crawl, tasks, metadata, logs,
               scheduled_crawls, telegram, filters, filter_groups):
    api.include_router(module.router)
app.include_router(api)

# Crawl agents: their own tokens, their own prefix, outside the login requirement.
app.include_router(agent_api.router, dependencies=[Depends(refresh_settings)])
app.add_middleware(agent_api.AgentBodyLimit)


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logging.getLogger("metaminer").error(f"Unhandled exception: {exc}", exc_info=True)
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})
