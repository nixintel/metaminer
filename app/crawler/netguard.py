"""
Which crawl targets are allowed: no internal addresses unless an admin allows them.

A target is blocked when its address isn't globally routable: private, loopback,
link-local (including the 169.254.169.254 cloud metadata address), shared
(100.64/10, which Tailscale uses), reserved or multicast, for IPv4 and IPv6. IPv6
forms that carry an IPv4 address (::ffff:a.b.c.d, 64:ff9b::a.b.c.d) are judged by
that address.

Two checks use these rules:

  - check_url(), before a crawl is accepted and on every request the crawler makes
    (redirects included). It needs no DNS: only the scheme, IP literals and
    localhost-style names. The API runs it without resolving names, so the central
    server never looks up the sites users ask about.
  - check_address(), on the address a hostname resolved to, at connection time
    (see app/crawler/guard_resolver.py). This catches names that point inside, and
    DNS answers that change after the first check.

With a proxy, the proxy resolves names, so only check_url() applies to targets.

The admin allowlist (CRAWLER_ALLOWED_INTERNAL_TARGETS) holds networks ("10.1.0.0/16"),
addresses ("192.168.1.20") and hostnames ("intranet.example", or "*.corp.example"
for a domain and all names under it). An allowed hostname is allowed whatever it
resolves to.

Stdlib only: crawl agents use this module too.
"""
from __future__ import annotations

import ipaddress
import re
import socket
from dataclasses import dataclass, field
from urllib.parse import urlsplit

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address
IPNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network

ALLOWED_SCHEMES = ("http", "https")
_NAT64 = ipaddress.ip_network("64:ff9b::/96")
# Names that always mean this machine or a metadata service, without DNS.
_LOCAL_NAMES = ("localhost", "localhost.localdomain", "ip6-localhost", "ip6-loopback",
                "metadata.google.internal", "metadata")
_HOSTNAME = re.compile(r"^(\*\.)?([a-z0-9_]([a-z0-9_-]{0,61}[a-z0-9_])?\.)*"
                       r"[a-z0-9_]([a-z0-9_-]{0,61}[a-z0-9_])?$")
# inet_aton accepts these shorthand IPv4 forms ("127.1", "0x7f000001", "2130706433");
# resolvers do too, so they're treated as addresses.
_IPV4_SHORTHAND = re.compile(r"^(0x[0-9a-f]+|[0-9]+)(\.(0x[0-9a-f]+|[0-9]+)){0,3}$")


class BlockedTarget(ValueError):
    """A crawl target that isn't allowed."""


@dataclass(frozen=True)
class Allowlist:
    networks: tuple[IPNetwork, ...] = ()
    hosts: frozenset[str] = frozenset()      # exact names
    domains: tuple[str, ...] = ()            # "*.corp.example" -> "corp.example"
    extra_hosts: frozenset[str] = field(default_factory=frozenset)  # e.g. the proxy

    def allows_ip(self, ip: IPAddress) -> bool:
        return any(ip in net for net in self.networks if net.version == ip.version)

    def allows_host(self, host: str) -> bool:
        host = _norm_host(host)
        if host in self.hosts or host in self.extra_hosts:
            return True
        return any(host == d or host.endswith("." + d) for d in self.domains)

    def with_host(self, host: str | None) -> "Allowlist":
        if not host:
            return self
        return Allowlist(self.networks, self.hosts, self.domains,
                         self.extra_hosts | {_norm_host(host)})


def _norm_host(host: str) -> str:
    return host.strip().rstrip(".").lower().strip("[]")


def parse_allowlist(entries) -> Allowlist:
    """Build an Allowlist from the setting's entries. Raises ValueError on a bad one."""
    networks, hosts, domains = [], set(), []
    for raw in entries or ():
        entry = str(raw).strip()
        if not entry:
            continue
        try:
            networks.append(ipaddress.ip_network(entry.strip("[]"), strict=False))
            continue
        except ValueError:
            pass
        name = _norm_host(entry)
        if not _HOSTNAME.match(name) or "*" in name[2:]:
            raise ValueError(f"not a network, address or hostname: {entry!r}")
        if name.startswith("*."):
            domains.append(name[2:])
        else:
            hosts.add(name)
    return Allowlist(tuple(networks), frozenset(hosts), tuple(domains))


def as_ip(host: str) -> IPAddress | None:
    """The address a host names literally, or None for a hostname."""
    host = _norm_host(host)
    try:
        return ipaddress.ip_address(host.split("%", 1)[0])  # drop an IPv6 zone
    except ValueError:
        pass
    if _IPV4_SHORTHAND.match(host):
        try:
            return ipaddress.IPv4Address(socket.inet_aton(host))
        except OSError:
            return None
    return None


def effective_ip(ip: IPAddress) -> IPAddress:
    """The IPv4 address inside an IPv4-mapped or NAT64 IPv6 address, else ip itself."""
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return ip.ipv4_mapped
        if ip in _NAT64:
            return ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    return ip


def is_blocked_ip(ip: IPAddress | str) -> bool:
    """True for any address that isn't globally routable unicast."""
    if isinstance(ip, str):
        ip = ipaddress.ip_address(ip)
    ip = effective_ip(ip)
    return not ip.is_global or ip.is_multicast


def _is_local_name(host: str) -> bool:
    return host in _LOCAL_NAMES or host.endswith(".localhost")


def check_url(url: str, allow: Allowlist = Allowlist()) -> None:
    """Refuse a URL whose scheme or literal host isn't allowed. Does no DNS lookups."""
    try:
        parts = urlsplit(url.strip())
        host = parts.hostname
    except ValueError as e:
        raise BlockedTarget(f"not a valid URL: {e}") from None
    if parts.scheme.lower() not in ALLOWED_SCHEMES:
        raise BlockedTarget("only http and https URLs can be crawled")
    if not host:
        raise BlockedTarget("the URL has no host")
    host = _norm_host(host)
    if allow.allows_host(host):
        return
    ip = as_ip(host)
    if ip is not None:
        check_address(host, ip, allow)
    elif _is_local_name(host):
        raise BlockedTarget(f"{host} is an internal name")


def check_address(host: str, ip: IPAddress | str, allow: Allowlist = Allowlist()) -> None:
    """Refuse a connection to an internal address, unless the host or address is allowed."""
    if isinstance(ip, str):
        ip = ipaddress.ip_address(ip.split("%", 1)[0])
    if allow.allows_host(host) or allow.allows_ip(ip) or allow.allows_ip(effective_ip(ip)):
        return
    if is_blocked_ip(ip):
        raise BlockedTarget(f"{host} is an internal address ({ip})")
