"""One .env serves every service: the API's settings skip keys meant for others."""
from pathlib import Path

import pytest

from config import Settings

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


def test_gui_only_keys_in_env_file_are_ignored(tmp_path):
    env = tmp_path / ".env"
    env.write_text(
        "SECRET_KEY=not-for-the-api\n"
        "GUI_LOGIN_MAX_FAILURES=20\n"
        "SESSION_COOKIE_SECURE=false\n"
        "CRAWLER_DEPTH_LIMIT=7\n"
    )
    s = Settings(_env_file=env)
    assert s.CRAWLER_DEPTH_LIMIT == 7
    assert not hasattr(s, "SECRET_KEY")


def test_env_example_loads(tmp_path):
    # Copying .env.example to .env, as the README says, must give a working API.
    Settings(_env_file=ROOT / ".env.example")
