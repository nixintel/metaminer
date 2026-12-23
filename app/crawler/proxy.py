"""The crawler's proxy URL, from the CRAWLER_PROXY* settings. Stdlib only: agents use it too."""
from __future__ import annotations

from urllib.parse import quote, unquote, urlsplit, urlunsplit


def proxy_url(raw: str, username: str = "", password: str = "", redact: bool = False) -> str | None:
    """The proxy URL Scrapy should use, with credentials percent-encoded.

    Returns None when no proxy is configured. A username given separately overrides
    one in the URL. With redact=True the password is replaced by '***' so the
    result is safe to log. Raises ValueError on a URL the crawler can't use.
    """
    raw = (raw or "").strip()
    if not raw:
        return None
    parts = urlsplit(raw)
    scheme = parts.scheme.lower()
    if scheme.startswith("socks"):
        raise ValueError(
            "CRAWLER_PROXY: SOCKS proxies are not supported by the crawler. "
            "Use an http:// or https:// proxy."
        )
    try:
        host, port = parts.hostname, parts.port
    except ValueError as e:
        raise ValueError(f"CRAWLER_PROXY has an invalid port: {e}") from None
    if scheme not in ("http", "https") or not host:
        raise ValueError(
            "CRAWLER_PROXY must be an http:// or https:// URL with a host, "
            "e.g. http://proxy.example.com:8080"
        )
    if username:
        user = username
    else:
        user = unquote(parts.username or "")
        password = unquote(parts.password or "")
    netloc = f"[{host}]" if ":" in host else host
    if port:
        netloc += f":{port}"
    if user:
        secret = "***" if redact else quote(password or "", safe="")
        netloc = f"{quote(user, safe='')}:{secret}@{netloc}"
    return urlunsplit((scheme, netloc, "", "", ""))
