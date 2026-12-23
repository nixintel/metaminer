"""Unit tests for app/services/runtime_settings.py: precedence, validation, applying, reloading."""
import pytest

from app.services import runtime_settings as rs
from config import PANEL_ONLY, Settings, settings

pytestmark = pytest.mark.unit


@pytest.fixture
def live(monkeypatch):
    """Let a test change the live settings; everything is put back afterwards."""
    for key in rs.BY_KEY:
        monkeypatch.setattr(settings, key, getattr(settings, key))
    monkeypatch.setattr(rs, "_overrides", {})
    monkeypatch.setattr(rs, "_state", type(rs._state)(loaded=False, version=None, checked_at=0.0))
    return settings


# ── Precedence ────────────────────────────────────────────────────────────────

def test_environment_cannot_set_the_proxy(monkeypatch, tmp_path):
    env = tmp_path / ".env"
    env.write_text("CRAWLER_PROXY_PASSWORD=from-dotenv\n")
    monkeypatch.setenv("CRAWLER_PROXY", "http://proxy.example:8080")
    monkeypatch.setenv("CRAWLER_PROXY_USERNAME", "someone")
    monkeypatch.setenv("CRAWLER_DEPTH_LIMIT", "6")
    s = Settings(_env_file=env)
    assert (s.CRAWLER_PROXY, s.CRAWLER_PROXY_USERNAME, s.CRAWLER_PROXY_PASSWORD) == ("", "", "")
    assert s.CRAWLER_DEPTH_LIMIT == 6  # everything else still comes from the environment


def test_panel_beats_environment(monkeypatch):
    monkeypatch.setenv("CRAWLER_DEPTH_LIMIT", "6")
    assert rs.build({"CRAWLER_DEPTH_LIMIT": 2}).CRAWLER_DEPTH_LIMIT == 2
    assert rs.build({}).CRAWLER_DEPTH_LIMIT == 6


def test_source_is_reported(monkeypatch):
    monkeypatch.setenv("CRAWLER_DEPTH_LIMIT", "6")
    monkeypatch.setenv("CRAWLER_PROXY", "http://ignored:1")
    items = {i["key"]: i for i in rs.describe({"CRAWLER_RETRY_TIMES": 5})}
    assert items["CRAWLER_DEPTH_LIMIT"]["source"] == "env"
    assert items["CRAWLER_RETRY_TIMES"]["source"] == "panel"
    assert items["CRAWLER_PROXY"]["source"] == "default"  # the environment doesn't count
    assert items["CRAWLER_PROXY"]["panel_only"] is True


# ── The PANEL table ───────────────────────────────────────────────────────────

def test_every_panel_setting_has_a_kind_and_valid_default():
    for key in rs.BY_KEY:
        assert rs.kind(key) in {"bool", "int", "float", "str", "choice", "list_str", "list_int", "secret"}
    assert {i["key"] for i in rs.describe({})} == set(rs.BY_KEY)
    assert PANEL_ONLY <= rs.BY_KEY.keys()


def test_connection_settings_and_secrets_stay_out_of_the_panel():
    for key in ("DATABASE_URL", "REDIS_URL", "CELERY_RESULT_BACKEND", "S3_ACCESS_KEY_ID",
                "S3_SECRET_ACCESS_KEY", "MANUAL_SUBMIT_ROOTS", "EXIFTOOL_PATH", "TEMP_DIR",
                "RETAINED_FILES_DIR", "TELEGRAM_API_HASH", "DEBUG"):
        assert key not in rs.BY_KEY


# ── Validation ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("values, key", [
    ({"CRAWLER_DEPTH_LIMIT": "deep"}, "CRAWLER_DEPTH_LIMIT"),
    ({"CRAWLER_DEPTH_LIMIT": -1}, "CRAWLER_DEPTH_LIMIT"),
    ({"CRAWL_URL_CONCURRENCY": 500}, "CRAWL_URL_CONCURRENCY"),
    ({"PASSWORD_MIN_LENGTH": 7}, "PASSWORD_MIN_LENGTH"),
    ({"LOG_LEVEL": "LOUD"}, "LOG_LEVEL"),
    ({"CRAWLER_USER_AGENT_PRESET": "netscape"}, "CRAWLER_USER_AGENT_PRESET"),
    ({"RETAINED_STORAGE": "ftp"}, "RETAINED_STORAGE"),
    ({"CRAWLER_RETRY_HTTP_CODES": ["x"]}, "CRAWLER_RETRY_HTTP_CODES"),
    ({"DATABASE_URL": "postgresql://elsewhere"}, "DATABASE_URL"),
])
def test_bad_values_name_their_setting(values, key):
    with pytest.raises(rs.InvalidSettings) as e:
        rs.build(values)
    assert key in e.value.errors


@pytest.mark.parametrize("values, text", [
    ({"CRAWLER_PROXY": "socks5://proxy:1080"}, "SOCKS"),
    ({"RETAINED_STORAGE": "s3"}, "S3_BUCKET"),
])
def test_rules_across_settings_still_apply(values, text):
    with pytest.raises(rs.InvalidSettings) as e:
        rs.build(values)
    assert text in str(e.value)


def test_strings_from_forms_are_coerced():
    s = rs.build({"CRAWLER_DEPTH_LIMIT": "4", "CRAWLER_AUTOTHROTTLE_ENABLED": "false",
                  "CRAWLER_DOWNLOAD_DELAY": "0.5"})
    assert (s.CRAWLER_DEPTH_LIMIT, s.CRAWLER_AUTOTHROTTLE_ENABLED, s.CRAWLER_DOWNLOAD_DELAY) == (4, False, 0.5)


# ── Applying ──────────────────────────────────────────────────────────────────

def test_apply_updates_the_shared_object_in_place(live):
    from app.extraction.settings import get_settings
    rs.apply({"CRAWLER_DEPTH_LIMIT": 8, "PDF_MODE_ENABLED": False})
    assert settings.CRAWLER_DEPTH_LIMIT == 8
    assert get_settings().PDF_MODE_ENABLED is False  # extraction reads the same object
    assert rs.current_overrides() == {"CRAWLER_DEPTH_LIMIT": 8, "PDF_MODE_ENABLED": False}

    rs.apply({})  # every override dropped: back to env/default
    assert settings.CRAWLER_DEPTH_LIMIT == Settings().CRAWLER_DEPTH_LIMIT


def test_refused_values_leave_settings_alone(live):
    before = settings.CRAWLER_DEPTH_LIMIT
    with pytest.raises(rs.InvalidSettings):
        rs.apply({"CRAWLER_DEPTH_LIMIT": 9, "PASSWORD_MIN_LENGTH": 1})
    assert settings.CRAWLER_DEPTH_LIMIT == before


def test_user_agent_follows_the_preset_unless_set(live):
    from config import USER_AGENT_PRESETS
    rs.apply({"CRAWLER_USER_AGENT_PRESET": "googlebot"})
    assert settings.CRAWLER_USER_AGENT == USER_AGENT_PRESETS["googlebot"]
    rs.apply({"CRAWLER_USER_AGENT_PRESET": "googlebot", "CRAWLER_USER_AGENT": "Custom/1.0"})
    assert settings.CRAWLER_USER_AGENT == "Custom/1.0"


def test_crawl_values_round_trip(live):
    rs.apply({"CRAWLER_PROXY": "http://proxy.example:3128", "CRAWLER_DEPTH_LIMIT": 1})
    values = rs.crawl_values()
    child = Settings()  # what a spawned process starts with: no proxy
    assert child.CRAWLER_PROXY == ""
    rs.apply(values, target=child)
    assert child.crawler_proxy_url() == "http://proxy.example:3128"
    assert child.CRAWLER_DEPTH_LIMIT == 1


def test_storage_follows_settings(live, tmp_path):
    from app.services.storage import LocalFileStore, S3FileStore, get_file_store
    assert isinstance(get_file_store(), LocalFileStore)
    rs.apply({"RETAINED_STORAGE": "s3", "S3_BUCKET": "b1"})
    store = get_file_store()
    assert isinstance(store, S3FileStore) and store.bucket == "b1"


# ── Describing ────────────────────────────────────────────────────────────────

def test_secrets_and_inline_passwords_are_hidden(live):
    rs.apply({"CRAWLER_PROXY": "http://me:hunter2@proxy.example:8080", "CRAWLER_PROXY_PASSWORD": "pw"})
    items = {i["key"]: i for i in rs.describe()}
    assert items["CRAWLER_PROXY"]["value"] == "http://me:***@proxy.example:8080"
    assert items["CRAWLER_PROXY_PASSWORD"]["value"] is None
    assert items["CRAWLER_PROXY_PASSWORD"]["is_set"] is True
    assert "hunter2" not in repr(rs.describe()) and "'pw'" not in repr(rs.describe())


# ── Reloading ─────────────────────────────────────────────────────────────────

class FakeLoad:
    def __init__(self, overrides):
        self.overrides, self.calls = overrides, 0

    async def __call__(self, db):
        self.calls += 1
        return dict(self.overrides)


@pytest.mark.settings_refresh
async def test_api_reloads_only_when_the_version_changes(live, monkeypatch):
    versions = iter(["v1", "v1", "v2"])

    async def read_version():
        return next(versions)

    load = FakeLoad({"CRAWLER_RETRY_TIMES": 4})
    monkeypatch.setattr(rs, "_read_version", read_version)
    monkeypatch.setattr(rs, "load_overrides", load)
    monkeypatch.setattr(rs, "CHECK_SECONDS", 0)

    await rs.maybe_refresh(None)
    assert (load.calls, settings.CRAWLER_RETRY_TIMES) == (1, 4)
    await rs.maybe_refresh(None)  # same version: no reload
    assert load.calls == 1
    load.overrides = {"CRAWLER_RETRY_TIMES": 2}
    await rs.maybe_refresh(None)
    assert (load.calls, settings.CRAWLER_RETRY_TIMES) == (2, 2)


@pytest.mark.settings_refresh
async def test_api_checks_at_most_every_few_seconds(live, monkeypatch):
    reads = []

    async def read_version():
        reads.append(1)
        return "v1"

    monkeypatch.setattr(rs, "_read_version", read_version)
    monkeypatch.setattr(rs, "load_overrides", FakeLoad({}))
    for _ in range(5):
        await rs.maybe_refresh(None)
    assert len(reads) == 1


@pytest.mark.settings_refresh
async def test_api_loads_once_even_without_redis(live, monkeypatch):
    async def no_redis():
        raise ConnectionError("redis down")

    load = FakeLoad({"CRAWLER_RETRY_TIMES": 4})
    monkeypatch.setattr(rs, "_read_version", no_redis)
    monkeypatch.setattr(rs, "load_overrides", load)
    monkeypatch.setattr(rs, "CHECK_SECONDS", 0)
    await rs.maybe_refresh(None)
    await rs.maybe_refresh(None)
    assert (load.calls, settings.CRAWLER_RETRY_TIMES) == (1, 4)


@pytest.mark.settings_refresh
async def test_bad_stored_values_keep_current_settings(live, monkeypatch):
    async def read_version():
        return "v1"

    monkeypatch.setattr(rs, "_read_version", read_version)
    monkeypatch.setattr(rs, "load_overrides", FakeLoad({"PASSWORD_MIN_LENGTH": 1}))
    before = settings.PASSWORD_MIN_LENGTH
    await rs.maybe_refresh(None)
    assert settings.PASSWORD_MIN_LENGTH == before


@pytest.mark.settings_refresh
def test_worker_reloads_only_when_the_version_changes(live, monkeypatch):
    versions = iter(["v1", "v1", "v2"])
    loaded = []

    async def fake_load(db):
        loaded.append(1)
        return {"CRAWLER_RETRY_TIMES": len(loaded)}

    monkeypatch.setattr(rs, "_read_version_sync", lambda: next(versions))
    monkeypatch.setattr(rs, "load_overrides", fake_load)
    monkeypatch.setattr(settings, "DATABASE_URL", "postgresql+asyncpg://u:p@127.0.0.1:1/none")
    # The worker opens its own engine; give it a session that never connects.
    import sqlalchemy.ext.asyncio as sa_async

    class NoEngine:
        async def dispose(self):
            pass

    monkeypatch.setattr(sa_async, "create_async_engine", lambda *a, **k: NoEngine())

    class FakeSession:
        def __init__(self, engine):
            pass

        async def __aenter__(self):
            return None

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(rs, "AsyncSession", FakeSession)

    rs.refresh_for_task()
    rs.refresh_for_task()
    assert len(loaded) == 1 and settings.CRAWLER_RETRY_TIMES == 1
    rs.refresh_for_task()
    assert len(loaded) == 2 and settings.CRAWLER_RETRY_TIMES == 2
