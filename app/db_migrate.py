"""
Database migrations: Alembic, plus a one-time catch-up for pre-Alembic databases.

Run as a deploy step, before the API and workers start:

    python -m app.cli db upgrade

What it does:
  1. Empty database: apply every Alembic migration.
  2. Database created before Alembic (has tables, no alembic_version): apply the
     old hand-written _LEGACY_MIGRATIONS (all idempotent) so it reaches the last
     pre-Alembic schema, check the baseline tables are present, and stamp it at
     the baseline revision. Then continue as normal.
  3. Apply any newer migrations ("alembic upgrade head").
  4. Seed the built-in default filters (idempotent).
"""
from __future__ import annotations

import asyncio
import logging
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine

from config import settings

logger = logging.getLogger("metaminer.db_migrate")

ROOT = Path(__file__).resolve().parent.parent
BASELINE_REVISION = "0001"

# Tables the baseline revision creates. A pre-Alembic database must have all of
# them (after the catch-up) before it is stamped at the baseline.
BASELINE_TABLES = {
    "projects", "tasks", "file_submissions", "metadata_records", "log_entries",
    "scheduled_crawls", "scheduled_telegram_scrapes", "telegram_credentials",
    "filters", "filter_groups", "filter_group_members", "metadata_filter_matches",
}

# The pre-Alembic schema changes, in order, exactly as init_db() applied them on
# top of create_all. Only used to catch up databases created before Alembic.
_LEGACY_MIGRATIONS = [
    # v0.2: HTTP change-detection headers for crawl deduplication
    "ALTER TABLE file_submissions ADD COLUMN IF NOT EXISTS http_etag VARCHAR(512)",
    "ALTER TABLE file_submissions ADD COLUMN IF NOT EXISTS http_last_modified VARCHAR(128)",
    # v0.3: Scrapy JOBDIR path for mid-crawl resume
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS crawl_jobdir TEXT",
    # v0.4: per-crawl cross-domain link following toggle
    "ALTER TABLE scheduled_crawls ADD COLUMN IF NOT EXISTS allow_cross_domain BOOLEAN NOT NULL DEFAULT FALSE",
    # v0.5: indices on log_entries filter columns
    "CREATE INDEX IF NOT EXISTS ix_log_entries_task_id ON log_entries (task_id)",
    "CREATE INDEX IF NOT EXISTS ix_log_entries_submission_id ON log_entries (submission_id)",
    # v0.6: "Interesting" flag on metadata records, with a partial index
    "ALTER TABLE metadata_records ADD COLUMN IF NOT EXISTS interesting BOOLEAN NOT NULL DEFAULT FALSE",
    "CREATE INDEX IF NOT EXISTS ix_metadata_records_interesting ON metadata_records (interesting) WHERE interesting = true",
    # v0.7: auto-tagging filters
    "ALTER TABLE metadata_records ADD COLUMN IF NOT EXISTS interesting_reason TEXT",
    "ALTER TABLE tasks ALTER COLUMN project_id DROP NOT NULL",
    # v0.8: filter groups. Backfill the match table from the legacy single
    # interesting_reason descriptor (FK-safe and idempotent).
    r"""
    INSERT INTO metadata_filter_matches (metadata_id, filter_id, matched_at)
    SELECT mr.id,
           (regexp_match(mr.interesting_reason, '\(filter #(\d+)\):'))[1]::int,
           now()
    FROM metadata_records mr
    WHERE mr.interesting = true
      AND mr.interesting_reason IS NOT NULL
      AND mr.interesting_reason <> 'manual'
      AND mr.interesting_reason ~ '\(filter #\d+\):'
      AND EXISTS (
            SELECT 1 FROM filters f
            WHERE f.id = (regexp_match(mr.interesting_reason, '\(filter #(\d+)\):'))[1]::int
          )
    ON CONFLICT (metadata_id, filter_id) DO NOTHING
    """,
]

# Default filters, seeded on every upgrade so common criteria are available out of
# the box. Each is inserted only if no filter with the same (filter_type, value)
# exists, so deleting one and redeploying re-creates it (as before Alembic, when
# this ran at API start-up).
_DEFAULT_FILTERS = [
    # name, filter_type, value
    ("Email addresses", "regex", r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
]


class MigrationError(RuntimeError):
    pass


def alembic_config(database_url: str | None = None) -> Config:
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "migrations"))
    cfg.attributes["database_url"] = database_url or settings.DATABASE_URL
    cfg.attributes["skip_logging_config"] = True
    return cfg


async def _existing_tables(url: str) -> set[str]:
    engine = create_async_engine(url)
    try:
        async with engine.connect() as conn:
            return set(await conn.run_sync(lambda c: inspect(c).get_table_names()))
    finally:
        await engine.dispose()


async def _catch_up_legacy(url: str) -> None:
    engine = create_async_engine(url)
    try:
        async with engine.begin() as conn:
            tables = set(await conn.run_sync(lambda c: inspect(c).get_table_names()))
            # Whole tables added by later pre-Alembic versions can't be recreated
            # here (current models have moved on), so refuse rather than guess.
            missing = BASELINE_TABLES - tables
            if missing:
                raise MigrationError(
                    "This database predates the last pre-Alembic release and is "
                    f"missing tables: {', '.join(sorted(missing))}. Start the "
                    "commit 864c39a API against it once (it creates them), then "
                    "run `python -m app.cli db upgrade` again."
                )
            for stmt in _LEGACY_MIGRATIONS:
                await conn.execute(text(stmt))
    finally:
        await engine.dispose()


async def _seed_default_filters(url: str) -> None:
    engine = create_async_engine(url)
    try:
        async with engine.begin() as conn:
            for name, ftype, value in _DEFAULT_FILTERS:
                exists = (await conn.execute(
                    text("SELECT 1 FROM filters WHERE filter_type = :ftype AND value = :value LIMIT 1"),
                    {"ftype": ftype, "value": value},
                )).first()
                if not exists:
                    await conn.execute(
                        text(
                            "INSERT INTO filters (name, filter_type, value, project_id, is_active, "
                            "created_at, updated_at) "
                            "VALUES (:name, :ftype, :value, NULL, true, now(), now())"
                        ),
                        {"name": name, "ftype": ftype, "value": value},
                    )
    finally:
        await engine.dispose()


def upgrade(database_url: str | None = None) -> None:
    """Bring the database to the latest schema. Safe to run on every deploy."""
    url = database_url or settings.DATABASE_URL
    cfg = alembic_config(url)
    tables = asyncio.run(_existing_tables(url))

    if "alembic_version" not in tables and tables & BASELINE_TABLES:
        logger.warning("Pre-Alembic database found; applying legacy migrations and "
                       "stamping it at revision %s", BASELINE_REVISION)
        asyncio.run(_catch_up_legacy(url))
        command.stamp(cfg, BASELINE_REVISION)

    command.upgrade(cfg, "head")
    asyncio.run(_seed_default_filters(url))
    logger.info("Database is at the latest revision")
