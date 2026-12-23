"""
MetaminerSpider — crawls a URL, discovers links, downloads target file types,
and saves them to a temp directory for metadata extraction.

Each downloaded file path is added to spider.downloaded_files for the caller to process.
Config-free: app/crawler/runner.py passes everything in, so crawl agents run it too.
"""
from pathlib import Path
from urllib.parse import urlparse
import scrapy
from scrapy.exceptions import StopDownload
from scrapy.http import HtmlResponse
from scrapy.linkextractors import LinkExtractor
from scrapy.spiders import CrawlSpider, Rule
from app.crawler.middlewares import OVERSIZED_META


class MetaminerSpider(CrawlSpider):
    name = "metaminer"

    custom_settings = {
        "DOWNLOADER_MIDDLEWARES": {
            "app.crawler.guard_resolver.TargetGuardMiddleware": 50,
            "app.crawler.middlewares.ProxyFallbackMiddleware": 740,
            "app.crawler.middlewares.ForceProxyMiddleware": 745,
            "scrapy.downloadermiddlewares.retry.RetryMiddleware": 550,
            "scrapy.downloadermiddlewares.httpproxy.HttpProxyMiddleware": 750,
            "app.crawler.middlewares.DownloadLimitsMiddleware": 900,
        },
    }

    def __init__(
        self,
        start_url: str,
        allowed_file_types: list[str] | None = None,
        full_download: bool = False,
        output_dir: Path | None = None,
        crawl_images: bool = False,
        allow_cross_domain: bool = False,
        result_queue=None,
        *args,
        **kwargs,
    ):
        self.start_urls = [start_url]
        parsed = urlparse(start_url)
        self.start_domain = parsed.hostname or parsed.netloc

        # When allow_cross_domain=False (default), restrict the crawl to the
        # start URL's domain via Scrapy's OffsiteMiddleware.  When True, leave
        # allowed_domains unset so off-site links (CDN hosts, asset servers, etc.)
        # are followed freely. OffsiteMiddleware compares against the bare
        # hostname, so this must not include a port.
        if not allow_cross_domain:
            self.allowed_domains = [self.start_domain]

        self.target_extensions = set(
            e.lower().lstrip(".")
            for e in (allowed_file_types or ())
        )
        if output_dir is None:
            raise ValueError("output_dir is required")
        self.output_dir = Path(output_dir)
        self.downloaded_files: list[str] = []
        self.source_urls: dict[str, str] = {}       # local_path -> source_url
        self.response_headers: dict[str, dict] = {} # local_path -> {etag, last_modified}
        self.failed_urls: list[dict[str, str]] = []
        self.failure_count: int = 0
        # Set True once the start URL returns a successful (2xx) response that reaches
        # parse_start_url. Stays False if the start URL is blocked/errors (e.g. geoblock,
        # 403/451, connection reset, timeout) so the caller can fail the task correctly.
        self.start_url_succeeded: bool = False
        self.full_download = full_download
        self.crawl_images = crawl_images
        self._result_queue = result_queue  # optional streaming queue

        # CrawlSpider._compile_rules() reads self.rules inside super().__init__(),
        # so setting the instance attribute here overrides the class-level default.
        # When crawl_images=True, also extract <img src> to discover embedded images.
        if crawl_images:
            self.rules = (
                Rule(
                    LinkExtractor(
                        deny_extensions=[],
                        tags=["a", "area", "img"],
                        attrs=["href", "src"],
                    ),
                    callback="parse_link",
                    follow=True,
                    errback="handle_error",
                    process_links="log_discovered_file_links",
                    process_request="_prioritize_file_requests",
                ),
            )

        super().__init__(*args, **kwargs)

    # deny_extensions=[] overrides Scrapy's built-in deny list, which blocks pdf,
    # doc, docx, xls, xlsx, ppt, pptx, mp3, mp4, zip, rar and many more by default.
    # We follow all links and filter by target_extensions in parse_link instead.
    rules = (
        Rule(
            LinkExtractor(deny_extensions=[]),
            callback="parse_link",
            follow=True,
            errback="handle_error",
            process_links="log_discovered_file_links",
            process_request="_prioritize_file_requests",
        ),
    )

    def _prioritize_file_requests(self, request, response):
        """
        Assign higher scheduler priority to file downloads vs HTML navigation.
        Also logs whether each file request will actually be downloaded or
        dropped by Scrapy's depth limit.
        """
        ext = Path(urlparse(request.url).path.lower()).suffix.lstrip(".")
        if ext in self.target_extensions:
            depth = request.meta.get("depth", 0)
            depth_limit = self.crawler.settings.getint("DEPTH_LIMIT", 0)
            if depth_limit and depth > depth_limit:
                self.logger.info(
                    "File outside depth limit - will NOT be downloaded | "
                    "ext=.%s | depth=%d | limit=%d | url=%s",
                    ext, depth, depth_limit, request.url,
                )
            else:
                self.logger.info(
                    "File scheduled for download | ext=.%s | depth=%d | url=%s",
                    ext, depth, request.url,
                )
            return request.replace(priority=10)
        return request

    def log_discovered_file_links(self, links):
        """
        Called by the Rule once per page response, with all links extracted from that page.
        Logs a summary count of target-extension files found; per-file depth status is
        logged in _prioritize_file_requests once the request depth is known.
        """
        file_links = [
            link for link in links
            if Path(urlparse(link.url).path.lower()).suffix.lstrip(".") in self.target_extensions
        ]

        if file_links:
            self.logger.info(
                "Page scan found %d target file link(s) | per-file download status logged below",
                len(file_links),
            )
        else:
            self.logger.info("Page scan found 0 target files on this page")

        return links

    async def start(self):
        # Settings are applied via CrawlerProcess; read them back from the
        # crawler settings object so the log reflects what Scrapy is actually using.
        self.logger.info(
            "Crawl starting | url=%s | start_domain=%s | depth_limit=%s | "
            "file_types=%s | partial_download=%s | autothrottle=%s | "
            "allow_cross_domain=%s",
            self.start_urls[0],
            self.start_domain,
            self.crawler.settings.getint("DEPTH_LIMIT"),
            sorted(self.target_extensions),
            self.crawler.settings.getbool("PARTIAL_DOWNLOAD_ENABLED"),
            self.crawler.settings.getbool("AUTOTHROTTLE_ENABLED"),
            not bool(getattr(self, "allowed_domains", None)),
        )
        # Attach handle_error as the errback to the start request(s). CrawlSpider does
        # not set one, so without this a failed/blocked start URL (geoblock, 403/451,
        # connection reset, timeout) is silently swallowed and the crawl closes as
        # "finished" with zero recorded failures. replace() preserves the callback.
        async for req in super().start():
            yield req.replace(errback=self.handle_error)

    def parse_start_url(self, response):
        # Reaching here means the start URL returned a response that passed the HTTP-error
        # middleware (a 2xx, or an allowed status) — the crawl genuinely began.
        self.start_url_succeeded = True
        content_type = (
            response.headers.get("Content-Type", b"")
            .decode("utf-8", errors="ignore")
            .split(";")[0]
            .strip()
        )
        self.logger.info(
            "Start URL response | status=%d | content-type=%s | url=%s",
            response.status, content_type, response.url,
        )
        if self.crawl_images:
            yield from self._extract_meta_image_requests(response)

    def handle_error(self, failure):
        url = failure.request.url if failure.request else "<unknown>"
        oversized = failure.request.meta.get(OVERSIZED_META) if failure.request else None
        if oversized and failure.check(StopDownload):
            # Stopped by DownloadLimitsMiddleware: a skip, not a failure.
            self.logger.info(
                "Skipped (oversized) | size>=%.1f MB | limit=%.0f MB | url=%s",
                oversized / (1024 * 1024),
                self.crawler.settings.getint("METAMINER_MAX_FILE_BYTES") / (1024 * 1024), url,
            )
            return None
        msg = repr(failure.value)
        self.logger.warning(
            "Request failed (retries exhausted) | url=%s | error=%s", url, msg
        )
        self.failed_urls.append({"url": url, "error": msg})
        self.failure_count += 1
        return None

    # Image URLs referenced in <meta>/<link> tags (og:image, twitter:image,
    # <link rel=preload as=image>, image_src) are invisible to Scrapy's
    # LinkExtractor, which only reads href/src on <a>/<area>/<img>. Extract them
    # explicitly so social-preview and preloaded images get discovered too.
    META_IMAGE_SELECTORS = (
        'meta[property="og:image"]::attr(content)',
        'meta[property="og:image:url"]::attr(content)',
        'meta[property="og:image:secure_url"]::attr(content)',
        'meta[name="twitter:image"]::attr(content)',
        'meta[name="twitter:image:src"]::attr(content)',
        'link[rel="preload"][as="image"]::attr(href)',
        'link[rel="image_src"]::attr(href)',
    )

    def _extract_meta_image_requests(self, response):
        """Yield download Requests for image URLs referenced in <meta>/<link> tags.

        Only HTML responses carry these. Each URL is absolutised, de-duplicated
        within the page, and routed through parse_link (which applies the
        target-extension and file-size filters). Scrapy's dupefilter, depth limit
        and offsite middleware apply just as they do for normal extracted links.
        """
        if not isinstance(response, HtmlResponse):
            return
        seen = set()
        for sel in self.META_IMAGE_SELECTORS:
            for raw in response.css(sel).getall():
                candidate = (raw or "").strip()
                if not candidate:
                    continue
                abs_url = response.urljoin(candidate)
                if abs_url in seen:
                    continue
                seen.add(abs_url)
                ext = Path(urlparse(abs_url).path.lower()).suffix.lstrip(".")
                self.logger.info(
                    "Meta/link image discovered | ext=%s | url=%s | from=%s",
                    f".{ext}" if ext else "<none>", abs_url, response.url,
                )
                yield scrapy.Request(
                    abs_url,
                    callback=self.parse_link,
                    errback=self.handle_error,
                    priority=10 if ext in self.target_extensions else 0,
                )

    def parse_link(self, response):
        url = response.url
        content_type = (
            response.headers.get("Content-Type", b"")
            .decode("utf-8", errors="ignore")
            .split(";")[0]
            .strip()
        )
        parsed = urlparse(url)
        path = parsed.path.lower()
        ext = Path(path).suffix.lstrip(".")

        self.logger.info(
            "Visited | status=%d | content-type=%s | ext=%s | url=%s",
            response.status,
            content_type,
            f".{ext}" if ext else "<none>",
            url,
        )

        if ext not in self.target_extensions:
            # HTML pages and other navigation links — skipped silently at DEBUG
            # to avoid flooding logs. File-type skips are logged at INFO.
            if ext in ("html", "htm", ""):
                self.logger.debug("Skipped (HTML/navigation) | url=%s", url)
                if self.crawl_images:
                    yield from self._extract_meta_image_requests(response)
            else:
                self.logger.info(
                    "Skipped (extension not in target list) | ext=.%s | "
                    "target_types=%s | url=%s",
                    ext,
                    sorted(self.target_extensions),
                    url,
                )
            return

        # CRAWLER_MAX_FILE_SIZE_MB is enforced during download by DownloadLimitsMiddleware.
        self.logger.info("File candidate | ext=.%s | url=%s", ext, url)

        # Save to temp dir
        raw_name = Path(parsed.path).name or "download"
        stem = Path(raw_name).stem[:200]  # guard against OS 255-byte filename limit
        suffix = Path(raw_name).suffix
        filename = stem + suffix
        dest = self.output_dir / filename
        # Avoid collisions
        counter = 1
        while dest.exists():
            dest = self.output_dir / f"{Path(filename).stem}_{counter}{Path(filename).suffix}"
            counter += 1

        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(response.body)

        self.downloaded_files.append(str(dest))
        self.source_urls[str(dest)] = url

        # Capture HTTP change-detection headers for deduplication
        etag = response.headers.get("ETag", b"").decode("utf-8", errors="ignore").strip().strip('"') or None
        last_modified = response.headers.get("Last-Modified", b"").decode("utf-8", errors="ignore").strip() or None
        self.response_headers[str(dest)] = {"etag": etag, "last_modified": last_modified}

        if self._result_queue is not None:
            self._result_queue.put({
                "type": "file",
                "path": str(dest),
                "source_url": url,
                "etag": etag,
                "last_modified": last_modified,
            })

        self.logger.info(
            "File saved | url=%s | dest=%s | bytes_written=%d | "
            "partial=%s | total_downloaded=%d",
            url,
            dest,
            len(response.body),
            "download_stopped" in response.flags,
            len(self.downloaded_files),
        )

    def closed(self, reason):
        self.logger.info(
            "Crawl finished | reason=%s | files_downloaded=%d | "
            "request_failures=%d | start_url=%s",
            reason,
            len(self.downloaded_files),
            self.failure_count,
            self.start_urls[0],
        )
        if self._result_queue is not None:
            self._result_queue.put({
                "type": "done",
                "failed_urls": self.failed_urls,
                "failure_count": self.failure_count,
                "closed_reason": str(reason),
                "start_url_succeeded": self.start_url_succeeded,
            })
