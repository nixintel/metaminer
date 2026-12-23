"""
Stop the crawler connecting to internal addresses (see app/crawler/netguard.py).

GuardResolver is Scrapy's caching resolver with a check on every answer, cached or
not: a name that resolves to a blocked address fails as if it didn't resolve. The
address it checks is the one the connection then uses, so a DNS answer that
changes between the first check and the connection can't slip past.

TargetGuardMiddleware checks every request's URL before it's sent: the scheme, IP
literals (which never reach the resolver) and localhost-style names. Redirects are
new requests, so they're checked too.

Twisted turns a refused answer into "no results for hostname lookup", so a crawl
reports a blocked name as a DNS failure; the "Blocked connection" warning logged
here says why.

Both read METAMINER_ALLOWED_INTERNAL_TARGETS (the allowlist) and METAMINER_PROXY_URL
from the Scrapy settings. The proxy's own host is always allowed. With a proxy, the
proxy resolves target names, so only the URL check applies to them.
"""
from __future__ import annotations

import logging
from urllib.parse import urlsplit

from scrapy.exceptions import IgnoreRequest
from scrapy.resolver import CachingThreadedResolver

from app.crawler.netguard import Allowlist, BlockedTarget, check_address, check_url, parse_allowlist

logger = logging.getLogger("metaminer.crawler.guard")

ALLOWLIST_SETTING = "METAMINER_ALLOWED_INTERNAL_TARGETS"


class BlockedAddress(IgnoreRequest):
    """The request was refused: its target is an internal address."""


def allowlist_from(settings) -> Allowlist:
    allow = parse_allowlist(settings.getlist(ALLOWLIST_SETTING))
    proxy = settings.get("METAMINER_PROXY_URL")
    return allow.with_host(urlsplit(proxy).hostname if proxy else None)


class GuardResolver(CachingThreadedResolver):
    def __init__(self, reactor, cache_size, timeout, allow: Allowlist = Allowlist()):
        super().__init__(reactor, cache_size, timeout)
        self.allow = allow

    @classmethod
    def from_crawler(cls, crawler, reactor):
        resolver = super().from_crawler(crawler, reactor)
        resolver.allow = allowlist_from(crawler.settings)
        return resolver

    def getHostByName(self, name, timeout=()):
        d = super().getHostByName(name, timeout)
        d.addCallback(self._check, name)
        return d

    def _check(self, address: str, name: str) -> str:
        try:
            check_address(name, address, self.allow)
        except BlockedTarget as e:
            logger.warning("Blocked connection | %s", e)
            raise BlockedAddress(str(e)) from None
        return address


class TargetGuardMiddleware:
    """Downloader middleware: refuse requests whose URL is never allowed."""

    def __init__(self, allow: Allowlist):
        self.allow = allow

    @classmethod
    def from_crawler(cls, crawler):
        return cls(allowlist_from(crawler.settings))

    def process_request(self, request):
        try:
            check_url(request.url, self.allow)
        except BlockedTarget as e:
            logger.warning("Blocked request | url=%s | %s", request.url, e)
            raise BlockedAddress(str(e)) from None
        return None
