"""DownloadLimitsMiddleware's header check, with the lengths Scrapy's handlers really send."""
import pytest
from scrapy import Request
from scrapy.exceptions import StopDownload
from twisted.web.iweb import UNKNOWN_LENGTH

from app.crawler.middlewares import OVERSIZED_META, DownloadLimitsMiddleware

pytestmark = pytest.mark.unit

MB = 1024 * 1024


def _mw():
    return DownloadLimitsMiddleware(max_file_bytes=10 * MB, partial_bytes=MB, partial_enabled=True)


@pytest.mark.parametrize("length", [UNKNOWN_LENGTH, None, -1])
def test_unknown_length_is_left_to_the_byte_count(length):
    # Twisted reports a response without Content-Length (e.g. chunked) as the
    # string UNKNOWN_LENGTH; HTTP/2 sends None. Neither is a size to compare.
    request = Request("https://example.com/page")
    _mw().headers_received(headers={}, body_length=length, request=request)
    assert OVERSIZED_META not in request.meta


def test_announced_oversize_is_stopped_at_the_headers():
    request = Request("https://example.com/big.bin")
    with pytest.raises(StopDownload):
        _mw().headers_received(headers={}, body_length=11 * MB, request=request)
    assert request.meta[OVERSIZED_META] == 11 * MB
