"""Fixtures for every test."""
import pytest


@pytest.fixture(autouse=True)
def _no_settings_reload(request, monkeypatch):
    """Tests don't reload admin-panel settings from Redis and Postgres before each
    request or Celery task: there's usually neither, and timeouts would slow every
    task test. Mark a test `settings_refresh` to keep the real functions."""
    if request.node.get_closest_marker("settings_refresh"):
        return
    from app.services import runtime_settings

    async def no_refresh(db):
        return None

    monkeypatch.setattr(runtime_settings, "maybe_refresh", no_refresh)
    monkeypatch.setattr(runtime_settings, "refresh_for_task", lambda: None)
