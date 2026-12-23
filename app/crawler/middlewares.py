"""
Downloader middlewares for the Metaminer spider.

DownloadLimitsMiddleware enforces limits while the body is still arriving:
  - METAMINER_MAX_FILE_BYTES: any response larger than this is stopped and
    skipped (marked with OVERSIZED_META so the spider logs a skip, not a failure).
  - Partial downloads (PARTIAL_DOWNLOAD_ENABLED / PARTIAL_DOWNLOAD_SIZE_MB): only
    the first N MB of each file response are kept. This is sufficient for exiftool
    to extract metadata from file headers (magic bytes, XMP, EXIF blocks, etc.)
    and is significantly faster than downloading complete files.

ForceProxyMiddleware and ProxyFallbackMiddleware route requests through
CRAWLER_PROXY.
"""
import logging
from pathlib import PurePosixPath
from urllib.parse import urlsplit

from scrapy import signals
from scrapy.exceptions import (
    DownloadCancelledError,
    IgnoreRequest,
    NotConfigured,
    StopDownload,
)

logger = logging.getLogger("metaminer.middlewares")

MB = 1024 * 1024

# Request.meta key set when a response was stopped for exceeding the size limit.
# Holds the size that triggered it (bytes received, or the declared Content-Length).
OVERSIZED_META = "metaminer_oversized_bytes"
_RECEIVED_META = "_metaminer_bytes_received"


# Content types for CRAWLER_FULL_FETCH_TYPES entries, so a file is recognised even
# when its URL has no matching extension. Extensions are matched too.
_FULL_FETCH_CONTENT_TYPES = {
    "pdf": ("application/pdf", "application/x-pdf"),
    "zip": ("application/zip", "application/x-zip-compressed"),
    "docx": ("application/vnd.openxmlformats-officedocument.wordprocessingml.document",),
    "xlsx": ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",),
    "pptx": ("application/vnd.openxmlformats-officedocument.presentationml.presentation",),
    "odt": ("application/vnd.oasis.opendocument.text",),
    "ods": ("application/vnd.oasis.opendocument.spreadsheet",),
    "odp": ("application/vnd.oasis.opendocument.presentation",),
}
_HTML_CONTENT_TYPES = ("text/html", "application/xhtml+xml")

# Request.meta key holding the partial-download limit chosen for this response.
_PARTIAL_LIMIT_META = "_metaminer_partial_limit"


class DownloadLimitsMiddleware:
    """Size limit and partial downloads, applied while the body is arriving.

    When the headers arrive, each response is classified:
      - HTML: never truncated (links may be anywhere in the page).
      - CRAWLER_FULL_FETCH_TYPES (by extension or Content-Type): fetched whole.
      - anything else, in partial mode: stopped once PARTIAL_DOWNLOAD_SIZE_MB
        has arrived, with StopDownload(fail=False) so the partial body is kept.
    Every response is also subject to METAMINER_MAX_FILE_BYTES.
    """

    def __init__(self, max_file_bytes: int, partial_bytes: int, partial_enabled: bool,
                 full_fetch_types: list[str] | tuple[str, ...] = ()):
        self.max_file_bytes = max_file_bytes
        self.max_bytes = partial_bytes
        self.enabled = partial_enabled
        self.full_fetch_exts = {t.lower().lstrip(".") for t in full_fetch_types}
        self.full_fetch_content_types = {
            ct for ext in self.full_fetch_exts for ct in _FULL_FETCH_CONTENT_TYPES.get(ext, ())
        }

    @classmethod
    def from_crawler(cls, crawler):
        mw = cls(
            max_file_bytes=crawler.settings.getint("METAMINER_MAX_FILE_BYTES", 0),
            partial_bytes=int(crawler.settings.getfloat("PARTIAL_DOWNLOAD_SIZE_MB", 2.0) * MB),
            partial_enabled=crawler.settings.getbool("PARTIAL_DOWNLOAD_ENABLED", True),
            full_fetch_types=crawler.settings.getlist("METAMINER_FULL_FETCH_TYPES"),
        )
        crawler.signals.connect(mw.headers_received, signal=signals.headers_received)
        crawler.signals.connect(mw.bytes_received, signal=signals.bytes_received)
        return mw

    def _partial_limit_for(self, request, headers) -> int | None:
        """The byte limit for this response in partial mode, or None to fetch it whole."""
        if not self.enabled:
            return None
        raw = headers.get(b"Content-Type") or headers.get("Content-Type") or b""
        if isinstance(raw, bytes):
            raw = raw.decode("latin-1", errors="ignore")
        content_type = raw.split(";")[0].strip().lower()
        if content_type in _HTML_CONTENT_TYPES:
            return None
        if content_type in self.full_fetch_content_types:
            return None
        ext = PurePosixPath(urlsplit(request.url).path.lower()).suffix.lstrip(".")
        if ext in self.full_fetch_exts:
            return None
        return self.max_bytes

    # --- signal handlers (run while the response is downloading) ----------

    def headers_received(self, headers, body_length, request, **kwargs):
        # Reset per-response state: retried and redirected requests copy meta.
        request.meta[_RECEIVED_META] = 0
        request.meta.pop(OVERSIZED_META, None)
        request.meta[_PARTIAL_LIMIT_META] = self._partial_limit_for(request, headers)
        # Without Content-Length, Twisted sends the string UNKNOWN_LENGTH (HTTP/2 sends
        # None); bytes_received enforces the limit then.
        if (self.max_file_bytes and isinstance(body_length, int)
                and body_length > self.max_file_bytes):
            self._stop_oversized(request, body_length)

    def bytes_received(self, data, request, **kwargs):
        received = request.meta.get(_RECEIVED_META, 0) + len(data)
        request.meta[_RECEIVED_META] = received
        if self.max_file_bytes and received > self.max_file_bytes:
            self._stop_oversized(request, received)
        limit = request.meta.get(_PARTIAL_LIMIT_META)
        if limit and received >= limit:
            # Keep what has arrived and pass it on as a normal response.
            raise StopDownload(fail=False)

    def _stop_oversized(self, request, size: int):
        request.meta[OVERSIZED_META] = size
        raise StopDownload(fail=True)

    # --- after the response has arrived -----------------------------------

    def process_response(self, request, response):
        limit = request.meta.get(_PARTIAL_LIMIT_META)
        if not limit:
            logger.info("Full response received | url=%s | size=%d bytes",
                        request.url, len(response.body))
            return response

        # The last chunk can overshoot the limit; trim to it exactly.
        if len(response.body) > limit:
            logger.info(
                "Partial download applied | url=%s | received=%d bytes | "
                "truncated_to=%d bytes (%.1f MB limit)",
                request.url, len(response.body), limit, limit / MB,
            )
            return response.replace(body=response.body[:limit])

        logger.info("Full file received | url=%s | size=%d bytes",
                    request.url, len(response.body))
        return response


# Request.meta key marking a request that ProxyFallbackMiddleware sent direct.
DIRECT_FALLBACK_META = "metaminer_proxy_fallback_direct"


class ForceProxyMiddleware:
    """Send every request through METAMINER_PROXY_URL.

    Scrapy's HttpProxyMiddleware only reads request.meta["proxy"] or environment
    variables, so this runs just before it (priority 745 < 750) and sets the meta
    key on every request: start URLs, followed links, redirects, retries and
    robots.txt all pass through here. It always overwrites, because Scrapy's
    redirect handling may clear the key and a missing proxy would mean a direct
    request. The only exception is a request ProxyFallbackMiddleware marked as a
    direct fallback, and only when CRAWLER_PROXY_FALLBACK_DIRECT is enabled.

    Disabled (NotConfigured) when no proxy is configured.
    """

    def __init__(self, proxy_url: str, allow_direct_fallback: bool):
        self.proxy_url = proxy_url
        self.allow_direct_fallback = allow_direct_fallback

    @classmethod
    def from_crawler(cls, crawler):
        proxy_url = crawler.settings.get("METAMINER_PROXY_URL")
        if not proxy_url:
            raise NotConfigured("no proxy configured")
        return cls(
            proxy_url=proxy_url,
            allow_direct_fallback=crawler.settings.getbool("METAMINER_PROXY_FALLBACK_DIRECT"),
        )

    def process_request(self, request):
        if self.allow_direct_fallback and request.meta.get(DIRECT_FALLBACK_META):
            request.meta["proxy"] = None  # None also stops env-var proxies being applied
            return None
        request.meta["proxy"] = self.proxy_url
        return None


class ProxyFallbackMiddleware:
    """Opt-in fallback: when the proxy fails, retry the request once directly.

    This exposes the crawler's real IP address, so it only runs when
    CRAWLER_PROXY_FALLBACK_DIRECT is enabled.
    """

    @classmethod
    def from_crawler(cls, crawler):
        if not (crawler.settings.get("METAMINER_PROXY_URL")
                and crawler.settings.getbool("METAMINER_PROXY_FALLBACK_DIRECT")):
            raise NotConfigured("direct fallback disabled")
        return cls()

    # Not proxy failures: size limits, deliberate stops and filtered requests.
    _NOT_PROXY_ERRORS = (StopDownload, DownloadCancelledError, IgnoreRequest)

    def process_exception(self, request, exception):
        if not request.meta.get("proxy") or request.meta.get(DIRECT_FALLBACK_META):
            return None
        if isinstance(exception, self._NOT_PROXY_ERRORS):
            return None

        logger.warning(
            "Proxy error, retrying DIRECTLY without the proxy "
            "(CRAWLER_PROXY_FALLBACK_DIRECT=true) | url=%s | error=%r",
            request.url,
            exception,
        )

        new_request = request.copy()
        new_request.meta.pop("proxy", None)
        new_request.meta[DIRECT_FALLBACK_META] = True
        new_request.dont_filter = True
        return new_request
