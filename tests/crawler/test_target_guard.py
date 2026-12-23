"""The crawler refuses internal addresses unless they're allowed (app/crawler/guard_resolver.py)."""
import socket

import pytest

from tests.crawler.conftest import Route, html

pytestmark = pytest.mark.local

NOTHING_ALLOWED = {"CRAWLER_ALLOWED_INTERNAL_TARGETS": "[]"}


def test_internal_start_url_is_never_requested(site, run_crawl):
    site.routes["/"] = html("/a.pdf")

    result = run_crawl(site.url("/"), env=NOTHING_ALLOWED)

    assert site.requests == [], "the crawler reached an internal address"
    assert result.done.get("start_url_succeeded") is False
    errors = " ".join(f["error"] for f in result.done.get("failed_urls", []))
    assert "is an internal address (127.0.0.1)" in errors


def test_redirect_to_an_internal_address_is_not_followed(site, run_crawl):
    # Allowed: this site's port on 127.0.0.1. Not allowed: the same machine as ::1
    # or "localhost", which a redirect points at.
    site.routes["/"] = html("/go")
    site.routes["/go"] = Route(status=302, headers={"Location": f"http://localhost:{site.port}/a.pdf"})
    site.routes["/a.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 a")

    result = run_crawl(site.url("/"), env={"CRAWLER_ALLOWED_INTERNAL_TARGETS": '["127.0.0.1"]'})

    assert "/go" in site.paths()
    assert "/a.pdf" not in site.paths()
    assert result.file_urls == []


def test_a_name_that_resolves_inside_is_blocked_at_connect_time(site, run_crawl):
    # This machine's own hostname resolves to one of its (private) addresses, and
    # no rule about names catches it: only the check on the DNS answer does.
    # Twisted reports a refused answer as "no results for hostname lookup" (the
    # child logs "Blocked connection"), so the proof is that allowing the name
    # makes the lookup succeed. The test site listens on 127.0.0.1 only, so the
    # allowed run then fails to connect instead.
    host = socket.gethostname()
    try:
        address = socket.gethostbyname(host)
    except OSError:
        pytest.skip("this machine's hostname doesn't resolve")
    from app.crawler.netguard import is_blocked_ip
    if not is_blocked_ip(address) or address.startswith("127."):
        pytest.skip("this machine's hostname doesn't resolve to a private address")
    site.routes["/"] = html()

    def errors(result):
        return " ".join(f["error"] for f in result.done.get("failed_urls", []))

    blocked = run_crawl(site.url("/", host=host), env=NOTHING_ALLOWED)
    allowed = run_crawl(site.url("/", host=host),
                        env={"CRAWLER_ALLOWED_INTERNAL_TARGETS": f'["{host}"]'})

    assert "no results for hostname lookup" in errors(blocked)
    assert errors(allowed) and "hostname lookup" not in errors(allowed)
    assert site.requests == []
