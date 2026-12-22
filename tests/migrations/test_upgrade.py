"""
`python -m app.cli db upgrade` brings both empty and pre-Alembic databases to a
schema identical to the models.

Each test gets its own throwaway database on the TEST_DATABASE_URL server.
"""
import asyncio
import os
import uuid
from pathlib import Path

import asyncpg
import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app import db_migrate
from app.database import Base
import app.models.registry  # noqa: F401

pytestmark = pytest.mark.integration

TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://metaminer:metaminer@localhost:5432/metaminer_test",
)
LEGACY_SCHEMA = Path(__file__).parent / "fixtures" / "legacy_schema.sql"


def _dsn(url) -> str:
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


@pytest.fixture
def database_url():
    """A fresh, empty database; dropped afterwards."""
    server = make_url(TEST_DATABASE_URL)
    name = f"mm_migrate_{uuid.uuid4().hex[:10]}"
    admin = _dsn(server)

    async def run(sql):
        conn = await asyncpg.connect(admin)
        try:
            await conn.execute(sql)
        finally:
            await conn.close()

    asyncio.run(run(f'CREATE DATABASE "{name}"'))
    url = server.set(database=name).render_as_string(hide_password=False)
    yield url
    asyncio.run(run(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))


def _sql(url: str, script: str):
    async def run():
        conn = await asyncpg.connect(_dsn(make_url(url)))
        try:
            return await conn.execute(script)
        finally:
            await conn.close()
    return asyncio.run(run())


def _fetch(url: str, query: str):
    async def run():
        conn = await asyncpg.connect(_dsn(make_url(url)))
        try:
            return await conn.fetch(query)
        finally:
            await conn.close()
    return asyncio.run(run())


def _schema_diff(url: str) -> list:
    async def run():
        engine = create_async_engine(url)
        try:
            async with engine.connect() as conn:
                return await conn.run_sync(lambda c: compare_metadata(
                    MigrationContext.configure(c, opts={"compare_type": True}), Base.metadata))
        finally:
            await engine.dispose()
    return asyncio.run(run())


def _head() -> str:
    return ScriptDirectory.from_config(db_migrate.alembic_config()).get_current_head()


def _assert_at_head_and_matches_models(url: str):
    assert [r["version_num"] for r in _fetch(url, "SELECT version_num FROM alembic_version")] == [_head()]
    assert _schema_diff(url) == []


def _default_filter_count(url: str) -> int:
    return _fetch(url, "SELECT count(*) AS n FROM filters WHERE name = 'Email addresses'")[0]["n"]


# --- empty database ------------------------------------------------------------

def test_empty_database_upgrades_to_models(database_url):
    db_migrate.upgrade(database_url)

    _assert_at_head_and_matches_models(database_url)
    assert _default_filter_count(database_url) == 1


def test_upgrade_is_idempotent(database_url):
    db_migrate.upgrade(database_url)
    db_migrate.upgrade(database_url)

    _assert_at_head_and_matches_models(database_url)
    assert _default_filter_count(database_url) == 1


# --- pre-Alembic databases -------------------------------------------------------

def _load_legacy(url: str):
    _sql(url, LEGACY_SCHEMA.read_text(encoding="utf-8"))
    _sql(url, "SET search_path = public")


def test_legacy_database_is_stamped_and_upgraded(database_url):
    _load_legacy(database_url)
    _sql(database_url, """
        INSERT INTO public.projects (id, name, created_at, updated_at) VALUES (1, 'Existing', now(), now());
        INSERT INTO public.tasks (id, project_id, task_type, status, files_found, files_processed,
                                  crawl_failures, skipped_duplicates, created_at)
            VALUES (1, 1, 'crawl', 'completed', 1, 1, 0, 0, now());
        INSERT INTO public.file_submissions (id, project_id, task_id, original_filename,
                                             submission_mode, retained, submitted_at)
            VALUES (1, 1, 1, 'a.pdf', 'crawl', false, now());
        INSERT INTO public.metadata_records (id, submission_id, raw_json, extracted_at, interesting)
            VALUES (1, 1, '{}', now(), false);
    """)

    db_migrate.upgrade(database_url)

    _assert_at_head_and_matches_models(database_url)
    assert [r["name"] for r in _fetch(database_url, "SELECT name FROM projects")] == ["Existing"]
    assert _fetch(database_url, "SELECT count(*) AS n FROM metadata_records")[0]["n"] == 1


def test_older_legacy_database_is_caught_up(database_url):
    # A database from before the v0.2-v0.7 hand-written migrations ran.
    _load_legacy(database_url)
    _sql(database_url, """
        DROP INDEX public.ix_log_entries_task_id;
        DROP INDEX public.ix_metadata_records_interesting;
        ALTER TABLE public.file_submissions DROP COLUMN http_etag, DROP COLUMN http_last_modified;
        ALTER TABLE public.tasks DROP COLUMN crawl_jobdir;
        ALTER TABLE public.scheduled_crawls DROP COLUMN allow_cross_domain;
        ALTER TABLE public.metadata_records DROP COLUMN interesting, DROP COLUMN interesting_reason;
    """)

    db_migrate.upgrade(database_url)

    _assert_at_head_and_matches_models(database_url)


def test_legacy_filter_matches_are_backfilled(database_url):
    _load_legacy(database_url)
    _sql(database_url, """
        INSERT INTO public.projects (id, name, created_at, updated_at) VALUES (1, 'P', now(), now());
        INSERT INTO public.filters (id, name, filter_type, value, is_active, created_at, updated_at)
            VALUES (7, 'Kw', 'keyword', 'secret', true, now(), now());
        INSERT INTO public.file_submissions (id, project_id, original_filename, submission_mode,
                                             retained, submitted_at)
            VALUES (1, 1, 'a.pdf', 'manual', false, now());
        INSERT INTO public.metadata_records (id, submission_id, raw_json, extracted_at, interesting,
                                             interesting_reason)
            VALUES (1, 1, '{}', now(), true, 'Kw (filter #7): matched');
    """)

    db_migrate.upgrade(database_url)

    rows = _fetch(database_url, "SELECT metadata_id, filter_id FROM metadata_filter_matches")
    assert [(r["metadata_id"], r["filter_id"]) for r in rows] == [(1, 7)]


def test_legacy_database_missing_tables_is_refused(database_url):
    _load_legacy(database_url)
    _sql(database_url, "DROP TABLE public.metadata_filter_matches")

    with pytest.raises(db_migrate.MigrationError, match="metadata_filter_matches"):
        db_migrate.upgrade(database_url)

    assert "alembic_version" not in {r["tablename"] for r in _fetch(
        database_url, "SELECT tablename FROM pg_tables WHERE schemaname = 'public'")}
