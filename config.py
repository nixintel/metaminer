from pathlib import Path
from typing import Literal
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from pydantic import Field, field_validator, model_validator
from pydantic_settings import PydanticBaseSettingsSource

from app.extraction.settings import ExtractionSettings, use_settings


# Preset user agents selectable via CRAWLER_USER_AGENT_PRESET.
# Set CRAWLER_USER_AGENT to a custom string to override the preset entirely.
USER_AGENT_PRESETS: dict[str, str] = {
    "chrome-windows": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    ),
    "chrome-mac": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    ),
    "chrome-linux": (
        "Mozilla/5.0 (X11; Linux x86_64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36"
    ),
    "firefox-windows": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:126.0) "
        "Gecko/20100101 Firefox/126.0"
    ),
    "firefox-mac": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 14.5; rv:126.0) "
        "Gecko/20100101 Firefox/126.0"
    ),
    "safari-mac": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) "
        "Version/17.4.1 Safari/605.1.15"
    ),
    "edge-windows": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/125.0.0.0 Safari/537.36 Edg/125.0.0.0"
    ),
    "googlebot": (
        "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
    ),
}


# Set only in the admin settings panel: the environment and .env can't set these,
# so proxy credentials never sit in a file or a container's environment.
PANEL_ONLY = frozenset({"CRAWLER_PROXY", "CRAWLER_PROXY_USERNAME", "CRAWLER_PROXY_PASSWORD"})


class _Without(PydanticBaseSettingsSource):
    """A settings source with some keys dropped."""

    def __init__(self, source: PydanticBaseSettingsSource, drop: frozenset[str]):
        super().__init__(source.settings_cls)
        self._source = source
        self._drop = {k.upper() for k in drop}

    def get_field_value(self, field, field_name):  # unused: __call__ does the work
        return None, field_name, False

    def __call__(self) -> dict:
        return {k: v for k, v in self._source().items() if k.upper() not in self._drop}


class Settings(ExtractionSettings):
    # PDF_MODE_ENABLED, EXIFTOOL_PATH, EXIFTOOL_TIMEOUT_SECONDS and TEMP_DIR are
    # inherited from ExtractionSettings (app/extraction/settings.py).

    # --- Application ---
    APP_NAME: str = "metaminer"
    APP_VERSION: str = "0.1.0"
    DEBUG: bool = False

    # --- Database ---
    DATABASE_URL: str = "postgresql+asyncpg://metaminer:metaminer@postgres:5432/metaminer"

    # --- Redis / Celery ---
    REDIS_URL: str = "redis://redis:6379/0"
    CELERY_RESULT_BACKEND: str = "redis://redis:6379/1"
    CELERY_TASK_CONCURRENCY: int = 4  # prefork processes in worker-bulk
    CRAWL_WORKER_COUNT: int = 1       # number of worker-crawl containers (docker-compose deploy.replicas)

    # --- Telegram scraper ---
    TELEGRAM_API_ID: int = 0          # from https://my.telegram.org — DB credentials used if 0
    TELEGRAM_API_HASH: str = ""       # as above
    TELEGRAM_SESSION_PATH: Path = Path("/app/data/telegram/anon.session")
    TELEGRAM_ALLOWED_FILE_TYPES: list[str] = Field(default=[
        # Documents
        "pdf", "doc", "docx", "odt", "rtf",
        # Spreadsheets
        "xls", "xlsx", "ods", "csv",
        # Presentations
        "ppt", "pptx", "odp",
        # Images
        "jpg", "jpeg", "png", "gif", "webp", "tiff", "bmp", "svg",
        # Video
        "mp4", "mov", "avi", "mkv", "wmv", "flv", "webm", "mpeg", "mpg",
        # Audio
        "mp3", "ogg", "wav", "flac", "aac",
        # Archives
        "zip", "rar", "7z", "tar", "gz",
        # Data / text
        "txt", "json", "xml",
    ])
    TELEGRAM_MAX_FILE_SIZE_MB: int = 100
    TELEGRAM_MAX_FILES: int = 100     # max files to download per task run
    TELEGRAM_DATE_RANGE_DAYS: int = 30  # default look-back window when no date_from given
    TELEGRAM_WORKER_COUNT: int = 1    # containers — keep at 1; anon.session is not multi-process safe

    # --- File Retention ---
    RETAIN_FILES: bool = False
    TEMP_FILE_TTL_HOURS: int = 1
    # Where retained files are kept: "local" (RETAINED_FILES_DIR, for development)
    # or "s3" (any S3-compatible store, for production).
    RETAINED_STORAGE: Literal["local", "s3"] = "local"
    RETAINED_FILES_DIR: Path = Path("/app/data/retained_files")
    S3_BUCKET: str = ""
    S3_PREFIX: str = "retained/"          # key prefix inside the bucket
    S3_ENDPOINT_URL: str = ""             # empty for AWS; set for MinIO, R2, etc.
    S3_REGION: str = ""
    # Leave both empty to use boto3's usual credential chain (env, profile, IAM role).
    S3_ACCESS_KEY_ID: str = ""
    S3_SECRET_ACCESS_KEY: str = ""

    @model_validator(mode="after")
    def validate_retained_storage(self):
        if self.RETAINED_STORAGE == "s3" and not self.S3_BUCKET:
            raise ValueError("RETAINED_STORAGE=s3 needs S3_BUCKET")
        if bool(self.S3_ACCESS_KEY_ID) != bool(self.S3_SECRET_ACCESS_KEY):
            raise ValueError("Set both S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY, or neither")
        return self

    # --- Crawler (Scrapy) ---
    CRAWLER_DEPTH_LIMIT: int = 3
    CRAWLER_DOWNLOAD_DELAY: float = 1.0
    CRAWLER_AUTOTHROTTLE_ENABLED: bool = True
    CRAWLER_AUTOTHROTTLE_MAX_DELAY: float = 10.0
    CRAWLER_CONCURRENT_REQUESTS: int = 8
    CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN: int = 4
    # Number of start URLs crawled concurrently *within* a single crawl task.
    # Each concurrent URL is an isolated Scrapy subprocess (~30-150MB RSS) plus a
    # short exiftool burst per downloaded file. Effective system-wide crawler
    # subprocess count = CRAWL_WORKER_COUNT × CRAWL_URL_CONCURRENCY, so keep the
    # product within the box's memory and Postgres max_connections budget.
    # Note: Scrapy politeness (DOWNLOAD_DELAY, per-domain limits, autothrottle) is
    # per-subprocess, so concurrent URLs to the SAME domain are not rate-coordinated.
    CRAWL_URL_CONCURRENCY: int = 3
    CRAWLER_ROBOTSTXT_OBEY: bool = True
    # Select a preset by name (see USER_AGENT_PRESETS above).
    # Set CRAWLER_USER_AGENT to a non-empty string to override the preset entirely.
    CRAWLER_USER_AGENT_PRESET: str = "chrome-windows"
    CRAWLER_USER_AGENT: str = ""  # resolved from preset at startup if left empty

    @model_validator(mode="after")
    def resolve_user_agent(self):
        if not self.CRAWLER_USER_AGENT:
            self.CRAWLER_USER_AGENT = USER_AGENT_PRESETS.get(
                self.CRAWLER_USER_AGENT_PRESET,
                USER_AGENT_PRESETS["chrome-windows"],
            )
        return self
    CRAWLER_ALLOWED_FILE_TYPES: list[str] = Field(
        default=[
            # Documents
            "pdf", "doc", "docx", "odt", "rtf",
            # Spreadsheets
            "xls", "xlsx", "ods", "csv",
            # Presentations
            "ppt", "pptx", "odp",
            # Images
            "jpg", "jpeg", "png", "gif", "tiff", "webp", "svg",
            # Audio / video
            "mp3", "mp4",
            # Data / text
            "txt", "json", "xml",
            # Archives
            "zip", "rar",
        ]
    )
    CRAWLER_MAX_FILE_SIZE_MB: int = 100

    # --- Retry / timeout ---
    CRAWLER_DOWNLOAD_TIMEOUT: int = 30
    CRAWLER_RETRY_ENABLED: bool = True
    CRAWLER_RETRY_TIMES: int = 3
    CRAWLER_RETRY_HTTP_CODES: list[int] = [500, 502, 503, 504, 522, 524, 408]
    CRAWLER_RETRY_PRIORITY_ADJUST: int = -1
    CRAWLER_RETRY_ON_TIMEOUT: bool = True
    CRAWLER_HTTPERROR_ALLOW_ALL: bool = False
    CRAWLER_HANDLE_HTTPSTATUS_LIST: list[int] = [200, 206]
    CRAWLER_DOWNLOAD_FAIL_ON_DATALOSS: bool = False

    # --- Proxy ---
    # Off by default. Set CRAWLER_PROXY to send every crawler request (start URLs,
    # links, redirects, retries, robots.txt) through an HTTP(S) proxy. The proxy
    # also resolves target hostnames. SOCKS (e.g. socks5://) is not supported.
    # Examples: http://proxy.example.com:8080
    #           http://user:pass@proxy.example.com:8080
    CRAWLER_PROXY: str = ""
    CRAWLER_PROXY_USERNAME: str = ""  # optional; overrides credentials in the URL
    CRAWLER_PROXY_PASSWORD: str = ""  # optional; used with CRAWLER_PROXY_USERNAME
    # When the proxy fails, retry the request directly (exposing this server's IP).
    # Off by default: with a proxy configured, nothing is ever sent directly.
    CRAWLER_PROXY_FALLBACK_DIRECT: bool = False

    @model_validator(mode="after")
    def validate_crawler_proxy(self):
        self.crawler_proxy_url()  # raises ValueError on a bad CRAWLER_PROXY
        return self

    def crawler_proxy_url(self, redact: bool = False) -> str | None:
        """The proxy URL Scrapy should use, with credentials percent-encoded.

        Returns None when no proxy is configured. With redact=True the password
        is replaced by '***' so the result is safe to log.
        """
        raw = self.CRAWLER_PROXY.strip()
        if not raw:
            return None
        parts = urlsplit(raw)
        scheme = parts.scheme.lower()
        if scheme.startswith("socks"):
            raise ValueError(
                "CRAWLER_PROXY: SOCKS proxies are not supported by the crawler. "
                "Use an http:// or https:// proxy."
            )
        try:
            host, port = parts.hostname, parts.port
        except ValueError as e:
            raise ValueError(f"CRAWLER_PROXY has an invalid port: {e}") from None
        if scheme not in ("http", "https") or not host:
            raise ValueError(
                "CRAWLER_PROXY must be an http:// or https:// URL with a host, "
                "e.g. http://proxy.example.com:8080"
            )
        if self.CRAWLER_PROXY_USERNAME:
            user, password = self.CRAWLER_PROXY_USERNAME, self.CRAWLER_PROXY_PASSWORD
        else:
            user = unquote(parts.username or "")
            password = unquote(parts.password or "")
        netloc = f"[{host}]" if ":" in host else host
        if port:
            netloc += f":{port}"
        if user:
            secret = "***" if redact else quote(password, safe="")
            netloc = f"{quote(user, safe='')}:{secret}@{netloc}"
        return urlunsplit((scheme, netloc, "", "", ""))

    # Follow <img src> in addition to <a href> to discover images embedded in pages.
    # Disabled by default — enabling it causes the crawler to request every image
    # on every HTML page (thumbnails, icons, etc.) which increases request volume.
    CRAWLER_FOLLOW_IMAGE_TAGS: bool = False

    # Allow the crawler to follow links to domains other than the start URL domain.
    # Disabled by default to keep crawls scoped to the target site.
    CRAWLER_ALLOW_CROSS_DOMAIN: bool = False

    # Internal addresses the crawler may reach (it reaches none by default): networks,
    # addresses, and hostnames ("*.corp.example" for a domain). See app/crawler/netguard.py.
    CRAWLER_ALLOWED_INTERNAL_TARGETS: list[str] = []

    @field_validator("CRAWLER_ALLOWED_INTERNAL_TARGETS")
    @classmethod
    def validate_internal_targets(cls, v: list[str]) -> list[str]:
        from app.crawler.netguard import parse_allowlist
        v = [e.strip() for e in v if e.strip()]
        parse_allowlist(v)  # raises ValueError on a bad entry
        return v

    # Where crawls run: "celery" (the worker-crawl service) or "agent" (crawl agents
    # claim them over /agent/v1). Manual and scheduled crawls follow it alike.
    CRAWL_BACKEND: Literal["celery", "agent"] = "celery"
    # Agent leases: a job goes back to the queue if its agent misses heartbeats this long.
    AGENT_LEASE_SECONDS: int = 90
    AGENT_HEARTBEAT_SECONDS: int = 20
    AGENT_JOB_MAX_ATTEMPTS: int = 3

    # Partial download: fetch only first N MB to extract header metadata (faster)
    CRAWLER_PARTIAL_DOWNLOAD_ENABLED: bool = True
    CRAWLER_PARTIAL_DOWNLOAD_SIZE_MB: int = 10
    # Always fetched whole (up to CRAWLER_MAX_FILE_SIZE_MB), even in partial mode:
    # these keep key structures at the end of the file (PDF xref and incremental
    # updates, which PDF rollback relies on; the ZIP central directory used by
    # Office and OpenDocument files). HTML is never truncated either.
    CRAWLER_FULL_FETCH_TYPES: list[str] = ["pdf", "docx", "xlsx", "pptx", "odt", "ods", "odp", "zip"]
    CRAWLER_FULL_DOWNLOAD_ENABLED: bool = True

    # --- Logging ---
    LOG_LEVEL: str = "INFO"
    LOG_FILE: Path = Path("/app/logs/metaminer.log")
    LOG_RETENTION_DAYS: int = 30
    LOG_DB_RETENTION_DAYS: int = 90
    LOG_MAX_FILE_SIZE_MB: int = 50
    LOG_BACKUP_COUNT: int = 5

    # --- Accounts and login ---
    SESSION_TTL_HOURS: int = 12           # a login lasts this long, then sign in again
    PASSWORD_MIN_LENGTH: int = 12
    LOGIN_MAX_FAILURES: int = 5           # failed logins per account before a lockout...
    LOGIN_LOCKOUT_MINUTES: int = 15       # ...lasting this long (counted in Redis)
    # Folders an admin may submit by server path (POST /submissions/manual).
    # Empty disables path submissions; everyone else uploads files instead.
    MANUAL_SUBMIT_ROOTS: list[Path] = []
    # Upload limit for POST /submissions/upload, per request.
    UPLOAD_MAX_MB: int = 500

    # --- API ---
    API_PREFIX: str = "/api/v1"
    DOCS_URL: str = "/docs"
    REDOC_URL: str = "/redoc"

    # --- Frontend ---
    FRONTEND_PORT: int = 5000
    API_BASE_URL: str = "http://api:8000"

    # One .env serves every service, so skip keys that belong to others
    # (SECRET_KEY, GUI_*, SESSION_COOKIE_SECURE are the GUI's).
    model_config = {"env_file": ".env", "env_file_encoding": "utf-8", "extra": "ignore"}

    @classmethod
    def settings_customise_sources(cls, settings_cls, init_settings, env_settings,
                                   dotenv_settings, file_secret_settings):
        # Explicit values (the panel's, passed by app.services.runtime_settings) win,
        # then the environment and .env, minus the panel-only keys.
        return (init_settings, _Without(env_settings, PANEL_ONLY),
                _Without(dotenv_settings, PANEL_ONLY), file_secret_settings)


settings = Settings()
use_settings(settings)  # extraction code reads this same object
