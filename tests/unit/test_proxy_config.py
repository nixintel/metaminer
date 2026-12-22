"""CRAWLER_PROXY validation and URL building."""
from urllib.parse import unquote, urlsplit

import pytest
from pydantic import ValidationError

from config import Settings

pytestmark = pytest.mark.unit


def make(**env) -> Settings:
    return Settings(_env_file=None, **env)


def test_no_proxy_by_default():
    assert make().crawler_proxy_url() is None


@pytest.mark.parametrize("raw, expected", [
    ("http://proxy.example.com:8080", "http://proxy.example.com:8080"),
    ("https://proxy.example.com", "https://proxy.example.com"),
    ("HTTP://Proxy.Example.com:3128/", "http://proxy.example.com:3128"),
    ("http://[::1]:8080", "http://[::1]:8080"),
])
def test_plain_proxy_urls(raw, expected):
    assert make(CRAWLER_PROXY=raw).crawler_proxy_url() == expected


def test_separate_credentials_are_percent_encoded():
    s = make(
        CRAWLER_PROXY="http://proxy.example.com:8080",
        CRAWLER_PROXY_USERNAME="us@er",
        CRAWLER_PROXY_PASSWORD="p:ss/w@rd#1",
    )
    parts = urlsplit(s.crawler_proxy_url())
    assert parts.hostname == "proxy.example.com"
    assert parts.port == 8080
    assert unquote(parts.username) == "us@er"
    assert unquote(parts.password) == "p:ss/w@rd#1"


def test_separate_credentials_without_port():
    # Previously produced "host:None".
    s = make(CRAWLER_PROXY="http://proxy.example.com",
             CRAWLER_PROXY_USERNAME="u", CRAWLER_PROXY_PASSWORD="p")
    assert s.crawler_proxy_url() == "http://u:p@proxy.example.com"


def test_credentials_in_url_are_kept():
    s = make(CRAWLER_PROXY="http://u%40x:p%3Aw@proxy.example.com:8080")
    assert s.crawler_proxy_url() == "http://u%40x:p%3Aw@proxy.example.com:8080"


def test_redacted_url_hides_password():
    s = make(CRAWLER_PROXY="http://u:secret@proxy.example.com:8080")
    assert s.crawler_proxy_url(redact=True) == "http://u:***@proxy.example.com:8080"


@pytest.mark.parametrize("raw", ["socks5://127.0.0.1:9050", "socks5h://u:p@host:1080", "socks4://h:1"])
def test_socks_is_rejected_at_startup(raw):
    with pytest.raises(ValidationError, match="SOCKS proxies are not supported"):
        make(CRAWLER_PROXY=raw)


@pytest.mark.parametrize("raw", ["proxy.example.com:8080", "ftp://proxy.example.com", "http://", "http://h:notaport"])
def test_malformed_proxy_is_rejected_at_startup(raw):
    with pytest.raises(ValidationError, match="CRAWLER_PROXY"):
        make(CRAWLER_PROXY=raw)


def test_fallback_direct_is_off_by_default():
    assert make().CRAWLER_PROXY_FALLBACK_DIRECT is False
