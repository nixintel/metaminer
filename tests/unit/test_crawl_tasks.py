"""
Unit tests for crawl task resume changes.

Covers:
  - Celery app-level acks_late / reject_on_worker_lost config
  - run_crawl_task decorator attributes (acks_late, max_retries)
  - the Scrapy settings a crawl runs with, and _run_scrapy_in_process handing them on
"""
import queue
import pytest

from app.workers.crawl_tasks import _run_scrapy_in_process, run_crawl_task
from app.workers.celery_app import celery_app

pytestmark = pytest.mark.unit


class TestCeleryAppConfig:
    def test_task_acks_late_is_true(self):
        assert celery_app.conf.task_acks_late is True

    def test_task_reject_on_worker_lost_is_true(self):
        assert celery_app.conf.task_reject_on_worker_lost is True


class TestCrawlTaskDecorator:
    def test_acks_late_is_true(self):
        assert run_crawl_task.acks_late is True

    def test_max_retries_is_three(self):
        assert run_crawl_task.max_retries == 3


class TestScrapySettings:
    """The Scrapy settings a crawl runs with (app/crawler/runner.py), from panel values."""

    @staticmethod
    def values(**over):
        from app.services.runtime_settings import crawl_values
        from config import Settings
        return {**crawl_values(Settings(CRAWLER_DEPTH_LIMIT=2)), **over}

    def test_jobdir_present_when_provided(self, tmp_path):
        from app.crawler.runner import scrapy_settings
        assert scrapy_settings(self.values(), jobdir=str(tmp_path))["JOBDIR"] == str(tmp_path)

    def test_jobdir_absent_when_none(self):
        from app.crawler.runner import scrapy_settings
        assert "JOBDIR" not in scrapy_settings(self.values())

    def test_depth_limit_falls_back_to_the_setting(self):
        from app.crawler.runner import scrapy_settings
        assert scrapy_settings(self.values())["DEPTH_LIMIT"] == 2

    def test_depth_limit_of_the_crawl_wins(self):
        from app.crawler.runner import scrapy_settings
        assert scrapy_settings(self.values(), depth_limit=5)["DEPTH_LIMIT"] == 5

    def test_guard_and_limits_are_set(self):
        from app.crawler.runner import scrapy_settings
        s = scrapy_settings(self.values(CRAWLER_MAX_FILE_SIZE_MB=7,
                                        CRAWLER_ALLOWED_INTERNAL_TARGETS=["10.0.0.0/8"]))
        assert s["TWISTED_DNS_RESOLVER"] == "app.crawler.guard_resolver.GuardResolver"
        assert s["METAMINER_ALLOWED_INTERNAL_TARGETS"] == ["10.0.0.0/8"]
        assert s["METAMINER_MAX_FILE_BYTES"] == 7 * 1024 * 1024
        assert "METAMINER_PROXY_URL" not in s

    def test_proxy_is_built_from_the_values(self):
        from app.crawler.runner import scrapy_settings
        s = scrapy_settings(self.values(CRAWLER_PROXY="http://proxy:3128",
                                        CRAWLER_PROXY_USERNAME="u", CRAWLER_PROXY_PASSWORD="p w"))
        assert s["METAMINER_PROXY_URL"] == "http://u:p%20w@proxy:3128"
        assert s["HTTPPROXY_ENABLED"] is True

    def test_crawl_keys_are_panel_settings(self):
        from app.crawler.runner import CRAWL_KEYS
        from app.services.runtime_settings import BY_KEY
        from app.services.agent_service import job_settings
        assert set(CRAWL_KEYS) <= BY_KEY.keys()
        assert set(CRAWL_KEYS) <= job_settings().keys()   # agents get every one


class TestRunScrapyInProcess:
    def test_passes_the_panel_values_to_the_runner(self, tmp_path, monkeypatch):
        import app.crawler.runner as runner
        from app.services import runtime_settings
        from config import settings
        # The child applies the overrides to the settings object: put them back after.
        monkeypatch.setattr(runtime_settings, "_overrides", {})
        for key in runtime_settings.BY_KEY:
            monkeypatch.setattr(settings, key, getattr(settings, key))
        calls = []
        monkeypatch.setattr(runner, "run_crawl", lambda *a, **k: calls.append((a, k)))
        _run_scrapy_in_process("https://example.com", None, 4, False, str(tmp_path),
                               queue.SimpleQueue(), settings_overrides={"CRAWLER_DEPTH_LIMIT": 9})
        (url, values, _q), kwargs = calls[0]
        assert url == "https://example.com" and values["CRAWLER_DEPTH_LIMIT"] == 9
        assert kwargs["depth_limit"] == 4 and kwargs["output_dir"] == str(tmp_path)

    def test_errors_are_sent_back(self, tmp_path, monkeypatch):
        import app.crawler.runner as runner

        def boom(*a, **k):
            raise RuntimeError("no reactor")
        monkeypatch.setattr(runner, "run_crawl", boom)
        q = queue.SimpleQueue()
        _run_scrapy_in_process("https://example.com", None, None, False, str(tmp_path), q)
        assert q.get_nowait() == {"error": "no reactor"}
