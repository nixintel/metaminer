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


# --- Partial downloads -------------------------------------------------------

PARTIAL_ENV = {"CRAWLER_PARTIAL_DOWNLOAD_SIZE_MB": "1"}


def _saved_size(result) -> int:
    from pathlib import Path
    assert len(result.files) == 1, result.files
    return Path(result.files[0]["path"]).stat().st_size


@pytest.mark.parametrize("send_length", [True, False], ids=["content-length", "no-content-length"])
def test_large_image_stops_transferring_early(site, run_crawl, send_length):
    result = _crawl_one(
        site, run_crawl, "/big.jpg",
        Route(content_type="image/jpeg", body=60 * MB, send_length=send_length),
        env=PARTIAL_ENV,
    )

    assert _saved_size(result) == 1 * MB
    assert result.done["failure_count"] == 0
    # Before the fix, all 60 MB were sent and then trimmed.
    assert site.bytes_sent["/big.jpg"] < 20 * MB


@pytest.mark.parametrize("path, content_type", [
    ("/report.pdf", "application/pdf"),
    ("/report.pdf", "application/octet-stream"),   # matched by extension
    ("/sheet.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    ("/letter.docx", "application/octet-stream"),
    ("/notes.odt", "application/vnd.oasis.opendocument.text"),
    ("/bundle.zip", "application/zip"),
])
def test_pdf_zip_and_office_files_are_fetched_whole(site, run_crawl, path, content_type):
    # Their key structures (PDF xref/incremental updates, ZIP central directory)
    # are at the end of the file.
    result = _crawl_one(
        site, run_crawl, path, Route(content_type=content_type, body=3 * MB),
        env=PARTIAL_ENV,
    )

    assert _saved_size(result) == 3 * MB


def test_large_html_is_not_truncated(site, run_crawl):
    padding = "<p>" + "x" * (3 * MB) + "</p>"
    site.routes["/"] = Route(
        body=f'<html><body>{padding}<a href="/tail.pdf">tail</a></body></html>'.encode()
    )
    site.routes["/tail.pdf"] = Route(content_type="application/pdf", body=b"%PDF-1.4 tail")

    result = run_crawl(site.url("/"), env=PARTIAL_ENV)

    assert result.file_urls == [site.url("/tail.pdf")]


def test_full_download_mode_fetches_whole_image(site, run_crawl):
    result = _crawl_one(
        site, run_crawl, "/big.jpg", Route(content_type="image/jpeg", body=3 * MB),
        env=PARTIAL_ENV, full_download=True,
    )

    assert _saved_size(result) == 3 * MB
