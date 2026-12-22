from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import DeclarativeBase
from config import settings


class Base(DeclarativeBase):
    pass


engine = create_async_engine(
    settings.DATABASE_URL,
    echo=settings.DEBUG,
    pool_pre_ping=True,
)

AsyncSessionLocal = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


# Schema changes live in Alembic migrations (migrations/), applied by the
# `python -m app.cli db upgrade` deploy step. See app/db_migrate.py.


async def get_db():
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


def make_task_session_factory():
    """
    Create a fresh async engine + session factory for use inside Celery tasks.

    asyncpg's connection pool is bound to the event loop it was created on.
    Each call to asyncio.run() in a Celery worker creates a new loop and then
    destroys it, so the module-level engine/AsyncSessionLocal cannot be safely
    reused across task executions in the same worker process.

    Callers MUST await engine.dispose() when done (use a try/finally block).
    Returns (engine, session_factory).

    Pool sizing: a crawl task runs up to CRAWL_URL_CONCURRENCY URLs at once, each
    holding a short-lived session per in-flight file, plus the progress committer.
    Size the pool to that peak (+2 headroom) so concurrent URLs never block on
    connection checkout. Note total DB connections across the system are roughly
    CRAWL_WORKER_COUNT × pool_size + the manual workers + the API engine — keep the
    sum under Postgres max_connections.
    """
    pool_size = max(5, settings.CRAWL_URL_CONCURRENCY + 2)
    task_engine = create_async_engine(
        settings.DATABASE_URL,
        pool_pre_ping=True,
        pool_size=pool_size,
        max_overflow=2,
    )
    session_factory = async_sessionmaker(
        task_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    return task_engine, session_factory
