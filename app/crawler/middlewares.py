"""
PartialDownloadMiddleware — truncates Scrapy responses after a configured byte limit.

Only first N MB of each file response are downloaded. This is sufficient for exiftool
to extract metadata from file headers (magic bytes, XMP, EXIF blocks, PDF header, etc.)
and is significantly faster than downloading complete files.

Set PARTIAL_DOWNLOAD_ENABLED=False in Scrapy settings to disable.
"""
import logging

from scrapy.exceptions import NotConfigured
from scrapy.http import Response

logger = logging.getLogger("metaminer.middlewares")


class PartialDownloadMiddleware:
    def __init__(self, max_bytes: int, enabled: bool):
        self.max_bytes = max_bytes
        self.enabled = enabled

    @classmethod
    def from_crawler(cls, crawler):
        max_mb = crawler.settings.getfloat("PARTIAL_DOWNLOAD_SIZE_MB", 2.0)
        enabled = crawler.settings.getbool("PARTIAL_DOWNLOAD_ENABLED", True)
        return cls(max_bytes=int(max_mb * 1024 * 1024), enabled=enabled)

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

    def process_exception(self, request, exception):
        if not request.meta.get("proxy") or request.meta.get(DIRECT_FALLBACK_META):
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
