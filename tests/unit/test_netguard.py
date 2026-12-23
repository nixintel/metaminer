"""Internal-address blocking: the rules, the allowlist, and the Scrapy hooks that apply them."""
import ast
import sys
from pathlib import Path

import pytest

from app.crawler import netguard
from app.crawler.netguard import BlockedTarget, check_address, check_url, is_blocked_ip, parse_allowlist

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("ip", [
    "127.0.0.1", "127.8.9.10", "10.0.0.1", "172.16.5.4", "192.168.1.1", "169.254.169.254",
    "100.64.0.1", "100.100.100.100",  # shared space, used by Tailscale
    "0.0.0.0", "255.255.255.255", "224.0.0.1", "239.1.2.3", "198.18.0.1", "192.0.2.1",
    "::1", "::", "fe80::1", "fc00::1", "fd7a:115c:a1e0::1", "ff02::1", "2001:db8::1",
    "::ffff:127.0.0.1", "::ffff:10.0.0.1", "64:ff9b::a9fe:a9fe",  # 169.254.169.254 via NAT64
])
def test_internal_addresses_are_blocked(ip):
    assert is_blocked_ip(ip)
    with pytest.raises(BlockedTarget):
        check_address("example.com", ip)


@pytest.mark.parametrize("ip", ["93.184.216.34", "1.1.1.1", "8.8.8.8", "2606:4700:4700::1111",
                                "::ffff:1.1.1.1"])
def test_public_addresses_pass(ip):
    assert not is_blocked_ip(ip)
    check_address("example.com", ip)


@pytest.mark.parametrize("url", [
    "http://127.0.0.1/", "https://10.1.2.3:8443/x", "http://[::1]:8000/", "http://[fe80::1%25eth0]/",
    "http://169.254.169.254/latest/meta-data/", "http://[::ffff:169.254.169.254]/",
    "http://localhost:5000/", "http://LOCALHOST./", "http://api.localhost/", "http://metadata.google.internal/",
    "http://2130706433/", "http://0x7f000001/", "http://127.1/", "http://017700000001/",
])
def test_internal_urls_are_refused(url):
    with pytest.raises(BlockedTarget):
        check_url(url)


@pytest.mark.parametrize("url", ["file:///etc/passwd", "ftp://example.com/", "gopher://x/",
                                 "javascript:alert(1)", "http:///nohost", "http://[::1/"])
def test_other_schemes_and_broken_urls_are_refused(url):
    with pytest.raises(BlockedTarget):
        check_url(url)


@pytest.mark.parametrize("url", ["https://example.com/", "http://93.184.216.34/", "http://[2606:4700::1]/",
                                 "https://intranet.example/"])
def test_public_urls_and_hostnames_pass_without_dns(url, monkeypatch):
    def no_dns(*a, **k):
        raise AssertionError("check_url must not resolve names")
    monkeypatch.setattr(netguard.socket, "getaddrinfo", no_dns)
    monkeypatch.setattr(netguard.socket, "gethostbyname", no_dns)
    check_url(url)


def test_allowlist_networks_addresses_and_hosts():
    allow = parse_allowlist(["10.1.0.0/16", "192.168.1.20", "::1", "intranet.corp", "*.lab.example"])
    check_url("http://10.1.200.3/", allow)
    check_url("http://192.168.1.20/", allow)
    check_url("http://[::1]/", allow)
    check_address("intranet.corp", "10.9.9.9", allow)          # an allowed name, wherever it points
    check_address("lab.example", "172.16.0.1", allow)
    check_address("box.lab.example", "172.16.0.1", allow)
    check_address("example.com", "::ffff:10.1.0.9", allow)    # mapped form of an allowed address
    for url in ("http://10.2.0.1/", "http://192.168.1.21/", "http://localhost/"):
        with pytest.raises(BlockedTarget):
            check_url(url, allow)
    with pytest.raises(BlockedTarget):
        check_address("evillab.example", "172.16.0.1", allow)


@pytest.mark.parametrize("entry", ["not a host!", "*", "a.*.b", "http://x/", "10.0.0.0/33"])
def test_bad_allowlist_entries_are_refused(entry):
    with pytest.raises(ValueError):
        parse_allowlist([entry])


def test_allowlist_setting_is_validated():
    from app.services.runtime_settings import InvalidSettings, build
    with pytest.raises(InvalidSettings) as e:
        build({"CRAWLER_ALLOWED_INTERNAL_TARGETS": ["10.0.0.0/8", "bad host!"]})
    assert "CRAWLER_ALLOWED_INTERNAL_TARGETS" in e.value.errors
    assert build({"CRAWLER_ALLOWED_INTERNAL_TARGETS": [" 10.0.0.0/8 ", ""]}) \
        .CRAWLER_ALLOWED_INTERNAL_TARGETS == ["10.0.0.0/8"]


def test_netguard_uses_only_the_standard_library():
    """Agents ship it: no app config, database or web framework imports."""
    tree = ast.parse(Path(netguard.__file__).read_text(encoding="utf-8"))
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            names.add(node.module.split(".")[0])
    assert names <= set(sys.stdlib_module_names) | {"__future__"}, names


# ── Scrapy hooks ──────────────────────────────────────────────────────────────

class _Settings(dict):
    def getlist(self, key):
        return list(self.get(key) or [])


def test_resolver_checks_every_answer(monkeypatch):
    from twisted.internet import defer
    from scrapy.resolver import CachingThreadedResolver
    from app.crawler.guard_resolver import BlockedAddress, GuardResolver

    answers = {"inside.example": "10.0.0.5", "outside.example": "93.184.216.34",
               "proxy.internal": "10.9.9.9"}
    monkeypatch.setattr(CachingThreadedResolver, "getHostByName",
                        lambda self, name, timeout=(): defer.succeed(answers[name]))
    resolver = GuardResolver.__new__(GuardResolver)
    resolver.allow = parse_allowlist([]).with_host("proxy.internal")

    got, errors = [], []
    for name in answers:
        d = resolver.getHostByName(name)
        d.addCallbacks(got.append, lambda f: errors.append(f.value))
    assert got == ["93.184.216.34", "10.9.9.9"]   # the proxy's own host is allowed
    assert len(errors) == 1 and isinstance(errors[0], BlockedAddress)
    assert "inside.example is an internal address (10.0.0.5)" in str(errors[0])


def test_resolver_reads_allowlist_and_proxy_from_settings():
    from app.crawler.guard_resolver import allowlist_from
    allow = allowlist_from(_Settings({"METAMINER_ALLOWED_INTERNAL_TARGETS": ["10.0.0.0/8"],
                                      "METAMINER_PROXY_URL": "http://user:pw@squid:3128"}))
    assert allow.allows_host("squid") and not allow.allows_host("other")
    check_address("x", "10.2.3.4", allow)


def test_middleware_refuses_internal_urls_and_redirect_targets():
    from scrapy import Request
    from app.crawler.guard_resolver import BlockedAddress, TargetGuardMiddleware

    mw = TargetGuardMiddleware(parse_allowlist(["192.168.5.0/24"]))
    assert mw.process_request(Request("https://example.com/")) is None
    assert mw.process_request(Request("http://192.168.5.9/")) is None
    for url in ("http://127.0.0.1/", "http://[::1]/", "http://localhost/", "http://169.254.169.254/"):
        with pytest.raises(BlockedAddress):
            mw.process_request(Request(url))


def test_crawler_process_uses_the_guards():
    from app.crawler.scrapy_crawler import MetaminerSpider
    mws = MetaminerSpider.custom_settings["DOWNLOADER_MIDDLEWARES"]
    assert "app.crawler.guard_resolver.TargetGuardMiddleware" in mws
    from app.crawler.runner import scrapy_settings
    from app.services.runtime_settings import crawl_values
    assert scrapy_settings(crawl_values())["TWISTED_DNS_RESOLVER"] == \
        "app.crawler.guard_resolver.GuardResolver"
