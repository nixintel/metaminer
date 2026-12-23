"""
HTTP-level fixtures: the real FastAPI app over httpx, on the test Postgres.

Each test gets one database connection inside an outer transaction that is rolled
back at the end. Request sessions join it with savepoints, so a request's commit
is visible to the next request but nothing outlives the test. `checkpoint()`
lets a test run a request and then undo it, so one seed serves many checks.

Celery dispatch, Redis and Telegram are stubbed: nothing leaves the process.
"""
from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

import app.models.registry  # noqa: F401
from app.database import Base, get_db
from app.models.file_submission import FileSubmission
from app.models.filter_criteria import FilterCriteria
from app.models.filter_group import FilterGroup
from app.models.log_entry import LogEntry
from app.models.metadata_record import MetadataRecord
from app.models.project import Project
from app.models.scheduled_crawl import ScheduledCrawl
from app.models.scheduled_telegram_scrape import ScheduledTelegramScrape
from app.models.task import Task
from app.models.user import ProjectMember
from app.services import auth_service

TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://metaminer:metaminer@localhost:5432/metaminer_test",
)

PASSWORD = "correct horse battery staple"
PERSONAS = ("anonymous", "outsider", "viewer", "editor", "owner", "admin")


class MemoryThrottle:
    """In-memory stand-in for the Redis login throttle."""

    def __init__(self):
        self.failures: dict[str, int] = {}

    async def is_locked(self, email: str) -> bool:
        return self.failures.get(email, 0) >= 5

    async def record_failure(self, email: str) -> None:
        self.failures[email] = self.failures.get(email, 0) + 1

    async def clear(self, email: str) -> None:
        self.failures.pop(email, None)


class _FakeCeleryTask:
    def __init__(self):
        self.calls = []

    def delay(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return SimpleNamespace(id="fake-celery-id")


@dataclass
class ProjectData:
    """One project's seeded records."""
    project: Project
    task: Task                 # crawl task started by `creator`
    other_task: Task           # crawl task started by the owner
    telegram_task: Task
    submission: FileSubmission
    record: MetadataRecord     # obtained by `task`
    other_record: MetadataRecord  # obtained by `other_task`
    log: LogEntry
    schedule: ScheduledCrawl
    telegram_schedule: ScheduledTelegramScrape
    filter: FilterCriteria
    group: FilterGroup

    @property
    def id(self) -> int:
        return self.project.id


@dataclass
class Seed:
    users: dict = field(default_factory=dict)    # persona -> User
    tokens: dict = field(default_factory=dict)   # persona -> bearer token
    a: ProjectData | None = None   # owner/editor/viewer are members of A
    b: ProjectData | None = None   # outsider owns B
    global_filter: FilterCriteria | None = None

    def headers(self, persona: str) -> dict:
        if persona == "anonymous":
            return {}
        return {"Authorization": f"Bearer {self.tokens[persona]}"}


async def _seed_project(db: AsyncSession, name: str, owner, creator) -> ProjectData:
    project = Project(name=name, owner_id=owner.id)
    db.add(project)
    await db.flush()
    db.add(ProjectMember(project_id=project.id, user_id=owner.id, role="owner"))

    def task(kind, by):
        return Task(project_id=project.id, task_type=kind, status="completed",
                    created_by_user_id=by.id, config_json="{}")

    t, other, tg = task("crawl", creator), task("crawl", owner), task("telegram", creator)
    db.add_all([t, other, tg])
    await db.flush()

    sub = FileSubmission(project_id=project.id, task_id=t.id, original_filename=f"{name}.pdf",
                         submission_mode="crawl")
    other_sub = FileSubmission(project_id=project.id, task_id=other.id,
                               original_filename=f"{name}-2.pdf", submission_mode="crawl")
    db.add_all([sub, other_sub])
    await db.flush()

    rec = MetadataRecord(submission_id=sub.id, raw_json=json.dumps({"Author": name}), author=name)
    other_rec = MetadataRecord(submission_id=other_sub.id, raw_json="{}", author=name)
    log = LogEntry(level="INFO", logger_name="test", message=f"log {name}", task_id=t.id)
    sched = ScheduledCrawl(project_id=project.id, url='["https://example.com/"]',
                           frequency_seconds=86400, created_by_user_id=creator.id)
    tg_sched = ScheduledTelegramScrape(project_id=project.id, channel="@example",
                                       frequency_seconds=86400, created_by_user_id=creator.id)
    flt = FilterCriteria(name=f"f-{name}", filter_type="keyword", value="x",
                         project_id=project.id, is_active=True)
    db.add_all([rec, other_rec, log, sched, tg_sched, flt])
    await db.flush()
    grp = FilterGroup(name=f"g-{name}", project_id=project.id, is_active=True)
    grp.filters = [flt]
    db.add(grp)
    await db.flush()
    return ProjectData(project, t, other, tg, sub, rec, other_rec, log, sched, tg_sched, flt, grp)


@pytest.fixture
async def api_conn():
    engine = create_async_engine(TEST_DATABASE_URL, echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    conn = await engine.connect()
    outer = await conn.begin()
    try:
        yield conn
    finally:
        await outer.rollback()
        await conn.close()
        async with engine.begin() as c:
            await c.run_sync(Base.metadata.drop_all)
        await engine.dispose()


@pytest.fixture
def session_factory(api_conn):
    def make() -> AsyncSession:
        return AsyncSession(bind=api_conn, join_transaction_mode="create_savepoint",
                            expire_on_commit=False)
    return make


@pytest.fixture
def stubs(monkeypatch, tmp_path):
    """Stub everything that would leave the process."""
    from app.workers import crawl_tasks, filter_tasks, manual_tasks, telegram_tasks
    from app.workers.celery_app import celery_app
    import app.routers.telegram as telegram_router
    import app.utils.cancel as cancel
    from config import settings

    fakes = {}
    for module, name in ((crawl_tasks, "run_crawl_task"), (filter_tasks, "run_filter_backfill"),
                         (manual_tasks, "run_manual_task"), (telegram_tasks, "run_telegram_task")):
        fakes[name] = _FakeCeleryTask()
        monkeypatch.setattr(module, name, fakes[name])

    async def no_credentials(db):
        return None

    def no_client(*a, **k):
        raise AssertionError("tests must not create a Telegram client")

    async def no_flag(*a, **k):
        return None

    monkeypatch.setattr(telegram_router, "get_credentials", no_credentials)
    monkeypatch.setattr(telegram_router, "make_client", no_client)
    monkeypatch.setattr(cancel, "async_set_cancel_flag", no_flag)
    monkeypatch.setattr(celery_app.control, "revoke", lambda *a, **k: None)
    monkeypatch.setattr(settings, "TEMP_DIR", tmp_path / "temp")
    roots = tmp_path / "manual"
    roots.mkdir()
    (roots / "file.txt").write_text("hello")
    monkeypatch.setattr(settings, "MANUAL_SUBMIT_ROOTS", [roots])

    # Settings panel: no Redis (tests/conftest.py also stops reloading between
    # requests), and whatever a test saves is put back afterwards.
    from app.services import runtime_settings
    announced = []

    async def record_announcement():
        announced.append(True)

    monkeypatch.setattr(runtime_settings, "publish_change", record_announcement)
    monkeypatch.setattr(runtime_settings, "_overrides", {})
    for key in runtime_settings.BY_KEY:
        monkeypatch.setattr(settings, key, getattr(settings, key))
    return SimpleNamespace(celery=fakes, manual_root=roots, settings_announced=announced)


@pytest.fixture
async def seed(session_factory) -> Seed:
    s = Seed()
    async with session_factory() as db:
        for persona in PERSONAS[1:]:
            s.users[persona] = await auth_service.create_user(
                db, f"{persona}@example.test", PASSWORD,
                role="admin" if persona == "admin" else "user")
        await db.flush()
        u = s.users
        s.a = await _seed_project(db, "Alpha", owner=u["owner"], creator=u["editor"])
        db.add_all([ProjectMember(project_id=s.a.id, user_id=u["editor"].id, role="editor"),
                    ProjectMember(project_id=s.a.id, user_id=u["viewer"].id, role="viewer")])
        s.b = await _seed_project(db, "Bravo", owner=u["outsider"], creator=u["outsider"])
        s.global_filter = FilterCriteria(name="global", filter_type="keyword", value="g",
                                         project_id=None, is_active=True)
        db.add(s.global_filter)
        for persona, user in u.items():
            s.tokens[persona], _ = await auth_service.create_session(db, user)
        await db.commit()
    return s


@pytest.fixture
async def client(session_factory, stubs):
    from app.main import app
    from app.routers.auth import get_login_throttle

    async def override_get_db():
        async with session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    throttle = MemoryThrottle()
    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_login_throttle] = lambda: throttle
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
    app.dependency_overrides.clear()


@pytest.fixture
def checkpoint(api_conn):
    """`async with checkpoint():` undoes every write made inside the block."""
    @asynccontextmanager
    async def _cp():
        sp = await api_conn.begin_nested()
        try:
            yield
        finally:
            if sp.is_active:
                await sp.rollback()
    return _cp
