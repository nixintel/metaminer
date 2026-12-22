"""Every crawler request goes through the configured proxy, and none go direct."""
import pytest

from tests.crawler.conftest import Route, html

pytestmark = pytest.mark.local


def _flaky_pdf():
    calls = {"n": 0}

    def route(site, record):
        calls["n"] += 1
        if calls["n"] == 1:
            return Route(status=503, content_type="text/plain", body=b"busy")
        return Route(content_type="application/pdf", body=b"%PDF-1.4 flaky")

    return route


def _build_site(site):
    site.routes["/"] = html("/page2.html", "/go", "/flaky.pdf")
    site.routes["/page2.html"] = html("/b.pdf")
    site.routes["/go"] = Route(status=302, headers={"Location": "/files/a.pdf"})
    site.routes["/files/a.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 a")
    site.routes["/b.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 b")
    site.routes["/flaky.pdf"] = _flaky_pdf()


def test_all_requests_use_the_proxy(site, proxy, run_crawl):
    _build_site(site)

    result = run_crawl(site.url("/"), env={"CRAWLER_PROXY": proxy.url})

    assert result.error is None
    assert sorted(result.file_urls) == sorted([
        site.url("/files/a.pdf"), site.url("/b.pdf"), site.url("/flaky.pdf"),
    ])
    paths = site.paths()
    # robots.txt, start URL, followed link, redirect source and target, and a retry.
    for p in ["/robots.txt", "/", "/page2.html", "/go", "/files/a.pdf", "/b.pdf"]:
        assert p in paths
    assert paths.count("/flaky.pdf") == 2
    direct = [r.path for r in site.requests if not r.proxied]
    assert direct == [], f"requests bypassed the proxy: {direct}"


def test_proxy_resolves_hostnames(site, proxy, run_crawl):
    # This hostname only resolves inside the test proxy, so the crawl can only
    # succeed if the crawler never looks it up itself.
    site.routes["/"] = html("/a.pdf")
    site.routes["/a.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 a")
    host = "target.metaminer-test.invalid"

    result = run_crawl(site.url("/", host=host), env={"CRAWLER_PROXY": proxy.url})

    assert result.error is None
    assert result.file_urls == [site.url("/a.pdf", host=host)]


def test_proxy_credentials_are_sent(site, proxy, run_crawl):
    site.routes["/"] = html()
    seen = []
    proxy.on_request = seen.append  # headers of each proxied request

    run_crawl(site.url("/"), env={
        "CRAWLER_PROXY": proxy.url,
        "CRAWLER_PROXY_USERNAME": "us@er",
        "CRAWLER_PROXY_PASSWORD": "p:ss",
    })

    import base64
    expected = "Basic " + base64.b64encode(b"us@er:p:ss").decode()
    assert seen and all(h.get("Proxy-Authorization") == expected for h in seen)


def test_proxy_down_sends_nothing_direct(site, dead_proxy_url, run_crawl):
    _build_site(site)

    result = run_crawl(site.url("/"), env={"CRAWLER_PROXY": dead_proxy_url})

    assert site.requests == []
    assert result.files == []
    assert result.done.get("start_url_succeeded") is False


def test_fallback_direct_is_opt_in(site, dead_proxy_url, run_crawl):
    site.routes["/"] = html("/a.pdf")
    site.routes["/a.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 a")

    result = run_crawl(site.url("/"), env={
        "CRAWLER_PROXY": dead_proxy_url,
        "CRAWLER_PROXY_FALLBACK_DIRECT": "true",
    })

    assert result.file_urls == [site.url("/a.pdf")]
    assert all(not r.proxied for r in site.requests)
