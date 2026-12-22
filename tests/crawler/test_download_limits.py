"""Size limit and partial downloads are enforced while the body is downloading."""
import pytest

from tests.crawler.conftest import Route, html

pytestmark = pytest.mark.local

MB = 1024 * 1024


def _crawl_one(site, run_crawl, path, route, *, env=None, full_download=False):
    site.routes["/"] = html(path)
    site.routes[path] = route
    return run_crawl(site.url("/"), env=env, full_download=full_download)


# --- CRAWLER_MAX_FILE_SIZE_MB ----------------------------------------------

@pytest.mark.parametrize("send_length", [True, False], ids=["content-length", "no-content-length"])
@pytest.mark.parametrize("full_download", [False, True], ids=["partial-mode", "full-mode"])
def test_oversized_file_is_stopped_and_skipped(site, run_crawl, send_length, full_download):
    result = _crawl_one(
        site, run_crawl, "/huge.pdf",
        Route(content_type="application/pdf", body=60 * MB, send_length=send_length),
        env={"CRAWLER_MAX_FILE_SIZE_MB": "2"},
        full_download=full_download,
    )

    assert result.files == []
    # Skipped, not a failure, and not retried.
    assert result.done["failure_count"] == 0
    assert site.paths().count("/huge.pdf") == 1
    # Stopped during transfer. Loopback socket buffers let a few MB through.
    assert site.bytes_sent["/huge.pdf"] < 20 * MB


def test_file_under_limit_without_content_length_is_saved(site, run_crawl, tmp_path):
    result = _crawl_one(
        site, run_crawl, "/ok.pdf",
        Route(content_type="application/pdf", body=b"%PDF-1.4 " + b"x" * MB, send_length=False),
        env={"CRAWLER_MAX_FILE_SIZE_MB": "2"},
    )

    assert result.file_urls == [site.url("/ok.pdf")]
    assert result.done["failure_count"] == 0
