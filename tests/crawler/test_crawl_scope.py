"""Crawl scope: sites on non-standard ports."""
import pytest

from tests.crawler.conftest import Route, html

pytestmark = pytest.mark.local


def test_site_on_non_standard_port_is_crawled(site, run_crawl):
    site.routes["/"] = html("/page2.html", "/report.pdf")
    site.routes["/page2.html"] = html("/deep.pdf")
    site.routes["/report.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 report")
    site.routes["/deep.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 deep")

    result = run_crawl(site.url("/"))

    assert result.error is None
    assert sorted(result.file_urls) == [site.url("/deep.pdf"), site.url("/report.pdf")]


def test_other_hosts_are_still_out_of_scope(site, run_crawl):
    # localhost and 127.0.0.1 are different hosts to the offsite filter.
    site.routes["/"] = html("/a.pdf", site.url("/b.pdf", host="localhost"))
    site.routes["/a.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 a")
    site.routes["/b.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 b")

    result = run_crawl(site.url("/"))

    assert result.file_urls == [site.url("/a.pdf")]
    assert "/b.pdf" not in site.paths()
