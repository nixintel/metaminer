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


class DownloadLimitsMiddleware:
    def __init__(self, max_file_bytes: int, partial_bytes: int, partial_enabled: bool):
        self.max_file_bytes = max_file_bytes
        self.max_bytes = partial_bytes
        self.enabled = partial_enabled

    @classmethod
    def from_crawler(cls, crawler):
        mw = cls(
            max_file_bytes=crawler.settings.getint("METAMINER_MAX_FILE_BYTES", 0),
            partial_bytes=int(crawler.settings.getfloat("PARTIAL_DOWNLOAD_SIZE_MB", 2.0) * MB),
            partial_enabled=crawler.settings.getbool("PARTIAL_DOWNLOAD_ENABLED", True),
        )
        crawler.signals.connect(mw.headers_received, signal=signals.headers_received)
        crawler.signals.connect(mw.bytes_received, signal=signals.bytes_received)
        return mw

    # --- signal handlers (run while the response is downloading) ----------

    def headers_received(self, headers, body_length, request, **kwargs):
        # Reset the counter: retried and redirected requests copy meta.
        request.meta[_RECEIVED_META] = 0
        request.meta.pop(OVERSIZED_META, None)
        if self.max_file_bytes and body_length and body_length > self.max_file_bytes:
            self._stop_oversized(request, body_length)

    def bytes_received(self, data, request, **kwargs):
        received = request.meta.get(_RECEIVED_META, 0) + len(data)
        request.meta[_RECEIVED_META] = received
        if self.max_file_bytes and received > self.max_file_bytes:
            self._stop_oversized(request, received)

    def _stop_oversized(self, request, size: int):
        request.meta[OVERSIZED_META] = size
        raise StopDownload(fail=True)

    # --- after the response has arrived -----------------------------------

    def process_response(self, request, response):
        if not self.enabled:
            return response

        # Only truncate file-type responses (not HTML pages used for link following)
        content_type = response.headers.get("Content-Type", b"").decode("utf-8", errors="ignore")
        if "text/html" in content_type:
            return response

        if len(response.body) > self.max_bytes:
            logger.info(
                "Partial download applied | url=%s | received=%d bytes | "
                "truncated_to=%d bytes (%.1f MB limit)",
                request.url,
                len(response.body),
                self.max_bytes,
                self.max_bytes / (1024 * 1024),
            )
            truncated_body = response.body[: self.max_bytes]
            return response.replace(body=truncated_body)

        logger.info(
            "Full file received | url=%s | size=%d bytes",
            request.url,
            len(response.body),
        )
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
