"""
Settings admins change in the GUI, applied without a restart.

Each setting listed in PANEL takes its value from, in order: the `app_settings`
table (set in the panel), the environment or .env, then the default in
config.Settings. PANEL_ONLY settings (the proxy) skip the environment.

Every process keeps the one `config.settings` object and updates it in place, so
code that reads `settings.X` when it runs sees the new value:

  - the API checks before handling a request, at most every CHECK_SECONDS;
  - Celery workers check when a task starts;
  - crawls pass their values to the Scrapy subprocess (see crawl_tasks).

A save stores a new random version in Redis; a process reloads from the database
when the version it last saw differs. If Redis is down, processes keep the values
they have and the process that made the change applies it at once.
"""
from __future__ import annotations

import asyncio
import logging
import time
import types
import typing
import uuid
from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

from pydantic import ValidationError
from pydantic_settings import DotEnvSettingsSource, EnvSettingsSource
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from config import PANEL_ONLY, USER_AGENT_PRESETS, Settings, settings

logger = logging.getLogger("metaminer.runtime_settings")

VERSION_KEY = "metaminer:settings_version"
CHECK_SECONDS = 5.0


@dataclass(frozen=True)
class PanelSetting:
    key: str
    section: str
    label: str
    help: str = ""
    restart: bool = False        # only takes effect when the service restarts
    secret: bool = False         # never sent back to the GUI
    choices: tuple[str, ...] | None = None
    min: float | None = 0        # numbers only
    max: float | None = None


_S = PanelSetting
PANEL: tuple[PanelSetting, ...] = (
    # --- Crawler ---
    _S("CRAWLER_DEPTH_LIMIT", "Crawler", "Link depth", "How many links deep to follow from a start URL. A crawl can set its own."),
    _S("CRAWLER_DOWNLOAD_DELAY", "Crawler", "Delay between requests (seconds)", "Per site, within one start URL."),
    _S("CRAWLER_AUTOTHROTTLE_ENABLED", "Crawler", "Autothrottle", "Slow down when a site responds slowly."),
    _S("CRAWLER_AUTOTHROTTLE_MAX_DELAY", "Crawler", "Autothrottle maximum delay (seconds)"),
    _S("CRAWLER_CONCURRENT_REQUESTS", "Crawler", "Requests at once", "Per start URL.", min=1),
    _S("CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN", "Crawler", "Requests at once per site", min=1),
    _S("CRAWL_URL_CONCURRENCY", "Crawler", "Start URLs crawled at once",
       "Within one crawl task. Each is a Scrapy process (30-150 MB) holding database connections.", min=1, max=32),
    _S("CRAWLER_ROBOTSTXT_OBEY", "Crawler", "Obey robots.txt", "A crawl can set its own."),
    _S("CRAWLER_USER_AGENT_PRESET", "Crawler", "User agent preset", choices=tuple(USER_AGENT_PRESETS)),
    _S("CRAWLER_USER_AGENT", "Crawler", "User agent", "Clear it to use the preset."),
    _S("CRAWLER_ALLOWED_FILE_TYPES", "Crawler", "File types to download", "Extensions, one per line or comma-separated."),
    _S("CRAWLER_MAX_FILE_SIZE_MB", "Crawler", "Largest file (MB)", "Bigger files stop downloading and are skipped.", min=1),
    _S("CRAWLER_PARTIAL_DOWNLOAD_SIZE_MB", "Crawler", "Partial download size (MB)",
       "In partial mode, how much of each file to fetch.", min=1),
    _S("CRAWLER_FULL_FETCH_TYPES", "Crawler", "Always fetch whole",
       "Types whose key data sits at the end of the file (PDF, Office). Fetched whole even in partial mode."),
    _S("CRAWLER_FOLLOW_IMAGE_TAGS", "Crawler", "Follow <img> tags", "Many more requests: every image on every page."),
    _S("CRAWLER_ALLOW_CROSS_DOMAIN", "Crawler", "Follow links to other sites"),
    _S("CRAWLER_DOWNLOAD_TIMEOUT", "Crawler", "Download timeout (seconds)", min=1),
    _S("CRAWLER_RETRY_ENABLED", "Crawler", "Retry failed requests"),
    _S("CRAWLER_RETRY_TIMES", "Crawler", "Retries"),
    _S("CRAWLER_RETRY_HTTP_CODES", "Crawler", "Retry on HTTP status", "Status codes, comma-separated."),
    _S("CRAWLER_RETRY_ON_TIMEOUT", "Crawler", "Retry on timeout"),
    _S("CRAWLER_RETRY_PRIORITY_ADJUST", "Crawler", "Retry priority change", "Negative runs retries later.", min=None),
    _S("CRAWLER_HTTPERROR_ALLOW_ALL", "Crawler", "Process error responses", "Pass 4xx/5xx pages to the spider."),
    _S("CRAWLER_HANDLE_HTTPSTATUS_LIST", "Crawler", "Accepted HTTP status", "Status codes, comma-separated."),
    _S("CRAWLER_DOWNLOAD_FAIL_ON_DATALOSS", "Crawler", "Fail on incomplete responses"),
    _S("CRAWLER_ALLOWED_INTERNAL_TARGETS", "Crawler", "Internal targets allowed",
       "Crawls never reach private, loopback, link-local or metadata addresses, except these: "
       "networks (10.1.0.0/16), addresses, or hostnames (*.corp.example for a domain). "
       "One per line. Through a proxy only addresses written in the URL can be checked."),
    # --- Proxy (panel only) ---
    _S("CRAWLER_PROXY", "Proxy", "Proxy URL",
       "http:// or https:// only; empty sends crawls direct. The proxy also resolves hostnames."),
    _S("CRAWLER_PROXY_USERNAME", "Proxy", "Proxy username", "Overrides a username in the URL."),
    _S("CRAWLER_PROXY_PASSWORD", "Proxy", "Proxy password", secret=True),
    _S("CRAWLER_PROXY_FALLBACK_DIRECT", "Proxy", "Go direct if the proxy fails",
       "Exposes this server's IP address. Off: nothing is ever sent direct."),
    # --- Extraction ---
    _S("PDF_MODE_ENABLED", "Extraction", "PDF rollback by default",
       "Also extract the previous version of edited PDFs. A submission can set its own."),
    _S("EXIFTOOL_TIMEOUT_SECONDS", "Extraction", "exiftool timeout (seconds)", min=1),
    # --- Retention ---
    _S("RETAINED_STORAGE", "Retention", "Where retained files go",
       "local: the server's disk (development). s3: an S3-compatible bucket (production). "
       "Files kept before a change stay where they are."),
    _S("S3_BUCKET", "Retention", "S3 bucket"),
    _S("S3_PREFIX", "Retention", "S3 key prefix"),
    _S("S3_ENDPOINT_URL", "Retention", "S3 endpoint URL", "Empty for AWS; set for MinIO, R2 and similar."),
    _S("S3_REGION", "Retention", "S3 region"),
    _S("TEMP_FILE_TTL_HOURS", "Retention", "Delete temp files after (hours)", min=1),
    # --- Agents ---
    _S("CRAWL_BACKEND", "Agents", "Run crawls on",
       "celery: this server's crawl worker. agent: crawl agents. Applies to crawls started "
       "after the change, manual and scheduled alike."),
    _S("AGENT_JOB_MAX_ATTEMPTS", "Agents", "Attempts per start URL",
       "A job goes back to the queue when its agent stops responding, until this many tries.",
       min=1, max=10),
    # --- Telegram ---
    _S("TELEGRAM_ALLOWED_FILE_TYPES", "Telegram", "File types to download", "Extensions, one per line or comma-separated."),
    _S("TELEGRAM_MAX_FILE_SIZE_MB", "Telegram", "Largest file (MB)", min=1),
    _S("TELEGRAM_MAX_FILES", "Telegram", "Files per run", min=1),
    _S("TELEGRAM_DATE_RANGE_DAYS", "Telegram", "Default look-back (days)", min=1),
    # --- Accounts ---
    _S("PASSWORD_MIN_LENGTH", "Accounts", "Shortest password", "Applies to new and changed passwords.", min=8, max=1024),
    _S("SESSION_TTL_HOURS", "Accounts", "Login lasts (hours)", "Applies to new logins.", min=1),
    _S("LOGIN_MAX_FAILURES", "Accounts", "Failed logins before lockout", "Per account.", min=1),
    _S("LOGIN_LOCKOUT_MINUTES", "Accounts", "Lockout (minutes)", min=1),
    _S("UPLOAD_MAX_MB", "Accounts", "Largest upload (MB)", "Per request, in the GUI and the API.", min=1),
    # --- Logs ---
    _S("LOG_LEVEL", "Logs", "Log level", restart=True, choices=("DEBUG", "INFO", "WARNING", "ERROR")),
    _S("LOG_DB_RETENTION_DAYS", "Logs", "Keep logs in the database (days)", min=1),
    _S("LOG_MAX_FILE_SIZE_MB", "Logs", "Log file size before rotating (MB)", restart=True, min=1),
    _S("LOG_BACKUP_COUNT", "Logs", "Rotated log files kept", restart=True),
)
del _S

BY_KEY = {p.key: p for p in PANEL}
SECTIONS = tuple(dict.fromkeys(p.section for p in PANEL))

assert PANEL_ONLY <= BY_KEY.keys()
assert all(k in Settings.model_fields for k in BY_KEY), "PANEL names a setting config.Settings lacks"


class InvalidSettings(ValueError):
    """Refused values: {key or "": message}."""

    def __init__(self, errors: dict[str, str]):
        super().__init__("; ".join(f"{k}: {v}" if k else v for k, v in errors.items()))
        self.errors = errors


# ── Types ─────────────────────────────────────────────────────────────────────

def kind(key: str) -> str:
    """How the GUI should show a setting: bool, int, float, str, choice, list_str, list_int, secret."""
    p = BY_KEY[key]
    if p.secret:
        return "secret"
    if p.choices:
        return "choice"
    ann = Settings.model_fields[key].annotation
    if typing.get_origin(ann) is typing.Literal:
        return "choice"
    if typing.get_origin(ann) is list:
        return "list_int" if typing.get_args(ann) == (int,) else "list_str"
    return {bool: "bool", int: "int", float: "float"}.get(ann, "str")


def choices(key: str) -> tuple[str, ...] | None:
    p = BY_KEY[key]
    if p.choices:
        return p.choices
    ann = Settings.model_fields[key].annotation
    if typing.get_origin(ann) is typing.Literal:
        return tuple(typing.get_args(ann))
    return None


def default(key: str):
    field = Settings.model_fields[key]
    return field.get_default(call_default_factory=True)


# ── Validation and applying ───────────────────────────────────────────────────

def build(overrides: dict) -> Settings:
    """Settings as they would be with these panel values. Raises InvalidSettings."""
    unknown = sorted(set(overrides) - BY_KEY.keys())
    if unknown:
        raise InvalidSettings({k: "not a setting the panel can change" for k in unknown})
    try:
        new = Settings(**overrides)
    except ValidationError as e:
        errors = {}
        for err in e.errors():
            key = str(err["loc"][0]) if err["loc"] else ""
            errors[key] = err["msg"].removeprefix("Value error, ")
        raise InvalidSettings(errors) from None

    errors = {}
    for key in overrides:
        p, value = BY_KEY[key], getattr(new, key)
        allowed = choices(key)
        if allowed and value not in allowed:
            errors[key] = f"must be one of: {', '.join(allowed)}"
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            if p.min is not None and value < p.min:
                errors[key] = f"must be at least {p.min:g}"
            elif p.max is not None and value > p.max:
                errors[key] = f"must be at most {p.max:g}"
    if errors:
        raise InvalidSettings(errors)
    return new


_overrides: dict = {}


def apply(overrides: dict, target: Settings | None = None) -> None:
    """Validate the panel values and copy the result into the live settings object."""
    global _overrides
    target = target if target is not None else settings
    new = build(overrides)
    for key in BY_KEY:
        setattr(target, key, getattr(new, key))
    if target is settings:
        _overrides = dict(overrides)


def current_overrides() -> dict:
    return dict(_overrides)


def crawl_values(target: Settings | None = None) -> dict:
    """Every panel value, for a process that can't see the panel (the Scrapy child)."""
    target = target if target is not None else settings
    return {key: getattr(target, key) for key in BY_KEY}


# ── Loading and change notices ────────────────────────────────────────────────

async def load_overrides(db: AsyncSession) -> dict:
    from app.models.app_setting import AppSetting
    rows = (await db.execute(select(AppSetting.key, AppSetting.value))).all()
    return {k: v for k, v in rows if k in BY_KEY}


_state = types.SimpleNamespace(loaded=False, version=None, checked_at=0.0)


def _apply_loaded(overrides: dict) -> None:
    try:
        apply(overrides)
    except InvalidSettings as e:
        # The stored values no longer validate (e.g. .env changed beneath them).
        # Keep what's running rather than half-applying.
        logger.error("Settings from the panel refused; keeping current values | %s", e)


async def _read_version() -> str | None:
    import redis.asyncio as aioredis
    async with aioredis.from_url(settings.REDIS_URL, decode_responses=True,
                                 socket_timeout=1, socket_connect_timeout=1) as r:
        return await r.get(VERSION_KEY)


def _read_version_sync() -> str | None:
    import redis
    with redis.from_url(settings.REDIS_URL, decode_responses=True,
                        socket_timeout=1, socket_connect_timeout=1) as r:
        return r.get(VERSION_KEY)


async def publish_change() -> None:
    """Tell other processes to reload. The caller has already committed."""
    version = uuid.uuid4().hex
    try:
        import redis.asyncio as aioredis
        async with aioredis.from_url(settings.REDIS_URL, decode_responses=True,
                                     socket_timeout=1, socket_connect_timeout=1) as r:
            await r.set(VERSION_KEY, version)
    except Exception as e:
        logger.warning("Couldn't announce a settings change; other services keep old values "
                       "until Redis is back and the next change | error=%s", e)
        return
    # This process already has the new values; don't reload them again.
    _state.version, _state.loaded, _state.checked_at = version, True, time.monotonic()


async def maybe_refresh(db: AsyncSession) -> None:
    """For the API: reload panel values if they changed elsewhere. Cheap when they haven't."""
    now = time.monotonic()
    if _state.loaded and now - _state.checked_at < CHECK_SECONDS:
        return
    _state.checked_at = now
    try:
        version = await _read_version()
    except Exception:
        if _state.loaded:
            return
        version = None
    if _state.loaded and version == _state.version:
        return
    try:
        _apply_loaded(await load_overrides(db))
    except Exception as e:
        logger.warning("Couldn't load settings from the database | error=%s", e)
        return
    _state.loaded, _state.version = True, version


def refresh_for_task() -> None:
    """For Celery workers, before each task: reload panel values if they changed."""
    try:
        version = _read_version_sync()
    except Exception:
        if _state.loaded:
            return
        version = None
    if _state.loaded and version == _state.version:
        return

    async def _load():
        from sqlalchemy.ext.asyncio import create_async_engine
        from sqlalchemy.pool import NullPool
        engine = create_async_engine(settings.DATABASE_URL, poolclass=NullPool)
        try:
            async with AsyncSession(engine) as db:
                return await load_overrides(db)
        finally:
            await engine.dispose()

    try:
        overrides = asyncio.run(_load())
    except Exception as e:
        logger.warning("Couldn't load settings from the database | error=%s", e)
        return
    _apply_loaded(overrides)
    _state.loaded, _state.version = True, version


# ── Describing, for the panel ─────────────────────────────────────────────────

def _env_keys() -> set[str]:
    found = set(EnvSettingsSource(Settings)()) | set(DotEnvSettingsSource(Settings)())
    return {k.upper() for k in found} - PANEL_ONLY


def _redact_url(url: str) -> str:
    parts = urlsplit(url)
    if not parts.password:
        return url
    host = parts.netloc.rsplit("@", 1)[1]
    return urlunsplit(parts._replace(netloc=f"{parts.username}:***@{host}"))


def describe(overrides: dict | None = None, target: Settings | None = None) -> list[dict]:
    """Every panel setting with its value, default and where the value comes from."""
    target = target if target is not None else settings
    overrides = current_overrides() if overrides is None else overrides
    env = _env_keys()
    out = []
    for p in PANEL:
        value = getattr(target, p.key)
        item = {
            "key": p.key,
            "section": p.section,
            "label": p.label,
            "help": p.help,
            "kind": kind(p.key),
            "choices": list(choices(p.key) or []) or None,
            "min": p.min if kind(p.key) in ("int", "float") else None,
            "max": p.max if kind(p.key) in ("int", "float") else None,
            "restart": p.restart,
            "panel_only": p.key in PANEL_ONLY,
            "source": "panel" if p.key in overrides else "env" if p.key in env else "default",
            "value": value,
            "default": default(p.key),
        }
        if p.secret:
            item["value"] = None
            item["default"] = None
            item["is_set"] = bool(value)
        elif p.key == "CRAWLER_PROXY" and value:
            item["value"] = _redact_url(value)
        out.append(item)
    return out
