"""
Run one crawl of one start URL, from plain settings values. No server config.

`values` holds the crawl settings by their panel names (CRAWLER_*): the Celery
crawl task passes runtime_settings.crawl_values(), a crawl agent the snapshot it
got with its job. run_crawl() runs Scrapy in the current process and blocks, so
callers start it in a spawned child. The spider streams messages to result_queue:

  {"type": "file", "path", "source_url", "etag", "last_modified"}   per file saved
  {"type": "done", "failed_urls", "failure_count", "closed_reason",
   "start_url_succeeded"}                                           at the end
"""
from __future__ import annotations

import logging
from collections.abc import Mapping
from pathlib import Path

from app.crawler.proxy import proxy_url

logger = logging.getLogger("metaminer.crawler.runner")

# The settings a crawl reads. Agents get these with each job.
CRAWL_KEYS = (
    "CRAWLER_DEPTH_LIMIT", "CRAWLER_DOWNLOAD_TIMEOUT", "CRAWLER_DOWNLOAD_DELAY",
    "CRAWLER_AUTOTHROTTLE_ENABLED", "CRAWLER_AUTOTHROTTLE_MAX_DELAY",
    "CRAWLER_CONCURRENT_REQUESTS", "CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN",
    "CRAWLER_ROBOTSTXT_OBEY", "CRAWLER_USER_AGENT", "CRAWLER_RETRY_ENABLED",
    "CRAWLER_RETRY_TIMES", "CRAWLER_RETRY_HTTP_CODES", "CRAWLER_RETRY_PRIORITY_ADJUST",
    "CRAWLER_RETRY_ON_TIMEOUT", "CRAWLER_HTTPERROR_ALLOW_ALL", "CRAWLER_HANDLE_HTTPSTATUS_LIST",
    "CRAWLER_DOWNLOAD_FAIL_ON_DATALOSS", "CRAWLER_PARTIAL_DOWNLOAD_SIZE_MB",
    "CRAWLER_MAX_FILE_SIZE_MB", "CRAWLER_FULL_FETCH_TYPES", "CRAWLER_ALLOWED_FILE_TYPES",
    "CRAWLER_ALLOWED_INTERNAL_TARGETS", "CRAWLER_FOLLOW_IMAGE_TAGS", "CRAWLER_ALLOW_CROSS_DOMAIN",
    "CRAWLER_PROXY", "CRAWLER_PROXY_USERNAME", "CRAWLER_PROXY_PASSWORD",
    "CRAWLER_PROXY_FALLBACK_DIRECT",
)


def crawl_proxy_url(values: Mapping, redact: bool = False) -> str | None:
    return proxy_url(values.get("CRAWLER_PROXY", ""), values.get("CRAWLER_PROXY_USERNAME", ""),
                     values.get("CRAWLER_PROXY_PASSWORD", ""), redact=redact)


def scrapy_settings(values: Mapping, *, depth_limit: int | None = None, full_download: bool = False,
                    robotstxt_obey: bool | None = None, jobdir: str | None = None) -> dict:
    """Scrapy's process settings for a crawl. A crawl's own options win over values."""
    v = values
    s = {
        **({"JOBDIR": jobdir} if jobdir else {}),
        "DEPTH_LIMIT": depth_limit if depth_limit is not None else v["CRAWLER_DEPTH_LIMIT"],
        "DOWNLOAD_TIMEOUT": v["CRAWLER_DOWNLOAD_TIMEOUT"],
        "DOWNLOAD_DELAY": v["CRAWLER_DOWNLOAD_DELAY"],
        "AUTOTHROTTLE_ENABLED": v["CRAWLER_AUTOTHROTTLE_ENABLED"],
        "AUTOTHROTTLE_MAX_DELAY": v["CRAWLER_AUTOTHROTTLE_MAX_DELAY"],
        "CONCURRENT_REQUESTS": v["CRAWLER_CONCURRENT_REQUESTS"],
        "CONCURRENT_REQUESTS_PER_DOMAIN": v["CRAWLER_CONCURRENT_REQUESTS_PER_DOMAIN"],
        "ROBOTSTXT_OBEY": robotstxt_obey if robotstxt_obey is not None else v["CRAWLER_ROBOTSTXT_OBEY"],
        "USER_AGENT": v["CRAWLER_USER_AGENT"],
        "RETRY_ENABLED": v["CRAWLER_RETRY_ENABLED"],
        "RETRY_TIMES": v["CRAWLER_RETRY_TIMES"],
        "RETRY_HTTP_CODES": v["CRAWLER_RETRY_HTTP_CODES"],
        "RETRY_PRIORITY_ADJUST": v["CRAWLER_RETRY_PRIORITY_ADJUST"],
        "RETRY_ON_TIMEOUT": v["CRAWLER_RETRY_ON_TIMEOUT"],
        "HTTPERROR_ALLOW_ALL": v["CRAWLER_HTTPERROR_ALLOW_ALL"],
        "HANDLE_HTTPSTATUS_LIST": v["CRAWLER_HANDLE_HTTPSTATUS_LIST"],
        "DOWNLOAD_FAIL_ON_DATALOSS": v["CRAWLER_DOWNLOAD_FAIL_ON_DATALOSS"],
        "PARTIAL_DOWNLOAD_ENABLED": not full_download,
        "PARTIAL_DOWNLOAD_SIZE_MB": v["CRAWLER_PARTIAL_DOWNLOAD_SIZE_MB"],
        # Enforced during download by DownloadLimitsMiddleware, with or without
        # Content-Length. Scrapy's own DOWNLOAD_MAXSIZE is disabled because its
        # cancellations can't be told apart from real download failures.
        "METAMINER_MAX_FILE_BYTES": v["CRAWLER_MAX_FILE_SIZE_MB"] * 1024 * 1024,
        "DOWNLOAD_MAXSIZE": 0,
        "METAMINER_FULL_FETCH_TYPES": v["CRAWLER_FULL_FETCH_TYPES"],
        # No internal addresses unless allowed (app/crawler/guard_resolver.py).
        "TWISTED_DNS_RESOLVER": "app.crawler.guard_resolver.GuardResolver",
        "METAMINER_ALLOWED_INTERNAL_TARGETS": v["CRAWLER_ALLOWED_INTERNAL_TARGETS"],
        "LOG_LEVEL": "INFO",
    }
    # Applied to every request by ForceProxyMiddleware (see middlewares.py).
    proxy = crawl_proxy_url(v)
    if proxy:
        s["HTTPPROXY_ENABLED"] = True
        s["METAMINER_PROXY_URL"] = proxy
        s["METAMINER_PROXY_FALLBACK_DIRECT"] = v["CRAWLER_PROXY_FALLBACK_DIRECT"]
    return s


def run_crawl(start_url: str, values: Mapping, result_queue, *, output_dir: str | Path,
              allowed_file_types: list[str] | None = None, depth_limit: int | None = None,
              full_download: bool = False, robotstxt_obey: bool | None = None,
              crawl_images: bool | None = None, allow_cross_domain: bool | None = None,
              jobdir: str | None = None) -> None:
    """Crawl start_url with Scrapy, in this process, until it finishes."""
    from scrapy.crawler import CrawlerProcess

    from app.crawler.scrapy_crawler import MetaminerSpider

    process_settings = scrapy_settings(values, depth_limit=depth_limit, full_download=full_download,
                                       robotstxt_obey=robotstxt_obey, jobdir=jobdir)
    if "METAMINER_PROXY_URL" in process_settings:
        logger.info("Crawler proxy enabled | proxy=%s | fallback_direct=%s",
                    crawl_proxy_url(values, redact=True), values["CRAWLER_PROXY_FALLBACK_DIRECT"])

    process = CrawlerProcess(settings=process_settings)
    process.crawl(
        MetaminerSpider,
        start_url=start_url,
        allowed_file_types=allowed_file_types or values["CRAWLER_ALLOWED_FILE_TYPES"],
        full_download=full_download,
        output_dir=Path(output_dir),
        crawl_images=crawl_images if crawl_images is not None else values["CRAWLER_FOLLOW_IMAGE_TAGS"],
        allow_cross_domain=(allow_cross_domain if allow_cross_domain is not None
                            else values["CRAWLER_ALLOW_CROSS_DOMAIN"]),
        result_queue=result_queue,
    )
    process.start()
