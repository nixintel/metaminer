"""
GUI login, session and CSRF handling, with the API faked at the HTTP layer.

The fake answers api_client's httpx calls with real httpx.Response objects, so
raise_for_status and the 401 handling run as they do against the real API.
"""
from __future__ import annotations

import os
import re
import subprocess
import sys

os.environ.setdefault("SECRET_KEY", "test-secret-key")

import httpx
import pytest

pytestmark = pytest.mark.unit

TOKEN = "tok-123"
ADMIN = {"id": 1, "email": "admin@example.test", "role": "admin", "is_active": True,
         "created_at": "2026-01-01T00:00:00Z"}
VIEWER = {"id": 2, "email": "viewer@example.test", "role": "user", "is_active": True,
          "created_at": "2026-01-01T00:00:00Z"}
PROJECT = {"id": 7, "name": "Alpha", "description": None, "owner_id": 1, "my_role": "viewer",
           "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"}
TASK = {"id": 3, "project_id": 7, "task_type": "crawl", "status": "running",
        "created_at": "2026-01-01T00:00:00Z", "config_json": "{}"}
RECORD = {"id": 5, "project_id": 7, "submission_id": 1, "raw_json": {"Author": "x"},
          "extracted_at": "2026-01-01T00:00:00Z", "matched_groups": [], "matched_filters": []}


def settings_panel(overrides=None):
    """What GET /admin/settings returns, built by the real code."""
    import json
    from app.services import runtime_settings as rs
    return json.loads(json.dumps({"sections": list(rs.SECTIONS),
                                  "settings": rs.describe(overrides or {})}))


class FakeAPI:
    def __init__(self):
        self.calls = []        # (method, path, headers, kwargs)
        self.status = {}       # (method, path) -> status override
        self.login_result = None
        self.extra = {}        # path -> payload, checked first

    def payload(self, method, path):
        if path in self.extra:
            return self.extra[path]
        if path == "/auth/login":
            return self.login_result
        if path.endswith("/members"):
            return [{"user_id": 1, "email": "admin@example.test", "role": "owner",
                     "created_at": "2026-01-01T00:00:00Z"}]
        table = {
            "/projects": [PROJECT], "/projects/7": PROJECT, "/users": [ADMIN, VIEWER],
            "/tasks": [TASK], "/tasks/3": TASK, "/tasks/summary": {},
            "/metadata": [RECORD], "/metadata/5": RECORD, "/logs": [],
            "/telegram/status": {"credentials_ok": True, "session_ok": True},
            "/admin/settings": settings_panel(), "/settings/limits": {"upload_max_mb": 500},
        }
        if path in table:
            return table[path]
        if path.startswith("/submissions/upload"):
            return {**TASK, "id": 9, "task_type": "manual"}
        return [] if method == "GET" else {}

    def __call__(self, method, url, headers=None, **kwargs):
        path = url.split("/api/v1", 1)[-1] if "/api/v1" in url else url
        self.calls.append((method, path, headers or {}, kwargs))
        status = self.status.get((method, path), 200)
        if path == "/auth/login" and self.login_result is None:
            status = 401
        if url.endswith("/healthcheck"):
            body = {"db": "ok", "redis": "ok", "exiftool": "ok"}
        elif status >= 400:
            body = {"detail": "Incorrect email or password" if status == 401 else "nope"}
        else:
            body = self.payload(method, path)
        return httpx.Response(status, json=body, request=httpx.Request(method, url))


@pytest.fixture
def api(monkeypatch):
    from frontend import api_client
    fake = FakeAPI()
    monkeypatch.setattr(api_client.httpx, "request", fake)
    monkeypatch.setattr(api_client.httpx, "get", lambda url, **kw: fake("GET", url, **kw))
    monkeypatch.setattr(api_client.httpx, "post", lambda url, **kw: fake("POST", url, **kw))
    return fake


@pytest.fixture
def gui(api):
    from frontend import app as gui_app
    gui_app.login_limiter._failures.clear()
    gui_app.app.config["TESTING"] = True
    return gui_app


@pytest.fixture
def client(gui):
    return gui.app.test_client()


def _csrf(client, path="/login"):
    html = client.get(path).get_data(as_text=True)
    return re.search(r'name="csrf_token" value="([^"]+)"', html).group(1)


def _login(client, api, user=ADMIN):
    api.login_result = {"token": TOKEN, "expires_at": "2026-12-31T00:00:00Z", "user": user}
    resp = client.post("/login", data={"email": user["email"], "password": "pw",
                                       "csrf_token": _csrf(client)})
    assert resp.status_code == 302
    return resp


def test_pages_require_login(client):
    resp = client.get("/projects")
    assert resp.status_code == 302
    assert resp.headers["Location"].startswith("/login?next=/projects")


def test_htmx_requests_get_a_full_page_redirect(client):
    resp = client.get("/metadata/results", headers={"HX-Request": "true"})
    assert resp.status_code == 204
    assert resp.headers["HX-Redirect"] == "/login"


def test_login_sets_token_and_api_calls_carry_it(client, api):
    _login(client, api)
    with client.session_transaction() as s:
        assert s["api_token"] == TOKEN
        assert s["user"]["role"] == "admin"
    api.calls.clear()
    assert client.get("/projects").status_code == 200
    sent = [c for c in api.calls if c[1] == "/projects"]
    assert sent and sent[0][2]["Authorization"] == f"Bearer {TOKEN}"


def test_session_cookie_flags(client, api):
    resp = _login(client, api)
    cookie = resp.headers["Set-Cookie"]
    assert "HttpOnly" in cookie
    assert "SameSite=Lax" in cookie


def test_login_without_csrf_token_is_refused(client, api):
    api.login_result = {"token": TOKEN, "expires_at": "x", "user": ADMIN}
    resp = client.post("/login", data={"email": "a@b.c", "password": "pw"})
    assert resp.status_code == 400
    assert not [c for c in api.calls if c[1] == "/auth/login"]


def test_post_without_csrf_token_is_refused_when_logged_in(client, api):
    _login(client, api)
    resp = client.post("/projects/new", data={"name": "x"})
    assert resp.status_code == 400
    resp = client.post("/projects/new", data={"name": "x"},
                       headers={"X-CSRFToken": _csrf(client, "/projects")})
    assert resp.status_code == 302


def test_wrong_password_shows_error(client, api):
    resp = client.post("/login", data={"email": "a@b.c", "password": "bad",
                                       "csrf_token": _csrf(client)})
    assert resp.status_code == 401
    assert "Incorrect email or password" in resp.get_data(as_text=True)


def test_failed_logins_are_limited_per_ip(client, api, gui, monkeypatch):
    monkeypatch.setattr(gui.login_limiter, "max_failures", 3)
    token = _csrf(client)
    for _ in range(3):
        assert client.post("/login", data={"email": "a@b.c", "password": "bad",
                                           "csrf_token": token}).status_code == 401
    api.calls.clear()
    api.login_result = {"token": TOKEN, "expires_at": "x", "user": ADMIN}
    resp = client.post("/login", data={"email": "a@b.c", "password": "right",
                                       "csrf_token": token})
    assert resp.status_code == 429
    assert not [c for c in api.calls if c[1] == "/auth/login"]  # never reached the API


def test_api_401_logs_the_user_out(client, api):
    _login(client, api)
    api.status[("GET", "/projects")] = 401
    resp = client.get("/projects")
    assert resp.status_code == 302 and resp.headers["Location"].startswith("/login")
    with client.session_transaction() as s:
        assert "api_token" not in s


@pytest.mark.parametrize("target", ["//evil.example/x", "https://evil.example/", "evil"])
def test_login_ignores_offsite_next(client, api, target):
    api.login_result = {"token": TOKEN, "expires_at": "x", "user": ADMIN}
    resp = client.post("/login", data={"email": "a@b.c", "password": "pw", "next": target,
                                       "csrf_token": _csrf(client)})
    assert resp.headers["Location"] == "/"


def test_login_follows_local_next(client, api):
    api.login_result = {"token": TOKEN, "expires_at": "x", "user": ADMIN}
    resp = client.post("/login", data={"email": "a@b.c", "password": "pw", "next": "/tasks?x=1",
                                       "csrf_token": _csrf(client)})
    assert resp.headers["Location"] == "/tasks?x=1"


def test_logout_revokes_and_clears(client, api):
    _login(client, api)
    resp = client.post("/logout", data={"csrf_token": _csrf(client, "/projects")})
    assert resp.status_code == 302
    assert [c for c in api.calls if c[1] == "/auth/logout"]
    assert client.get("/projects").status_code == 302


def test_upload_streams_files_to_the_api(client, api):
    import io
    _login(client, api)
    api.calls.clear()
    resp = client.post("/submit/manual", data={
        "project_id": "7", "csrf_token": _csrf(client, "/submit/manual"),
        "files": [(io.BytesIO(b"hello"), "a.pdf"), (io.BytesIO(b"world"), "sub/b.docx")],
    }, content_type="multipart/form-data")
    assert resp.status_code == 302 and resp.headers["Location"] == "/tasks/9"
    (call,) = [c for c in api.calls if c[1] == "/submissions/upload"]
    _, _, headers, kwargs = call
    assert headers["Authorization"] == f"Bearer {TOKEN}"
    assert kwargs["data"]["project_id"] == "7"
    names = [f[1][0] for f in kwargs["files"]]
    assert names == ["a.pdf", "b.docx"]


def test_users_page_is_admin_only(client, api):
    _login(client, api, user=VIEWER)
    assert client.get("/users").status_code == 403
    assert client.get("/settings").status_code == 403


PAGES = ["/", "/account", "/projects", "/projects/7", "/projects/new", "/projects/7/edit",
         "/submit/manual", "/submit/crawl", "/tasks", "/tasks/3", "/tasks/3/_progress",
         "/metadata", "/metadata/5", "/logs", "/scheduled-crawls", "/scheduled-crawls/new",
         "/filters", "/filters/new", "/filter-groups", "/filter-groups/new", "/telegram"]


@pytest.mark.parametrize("user", [ADMIN, VIEWER], ids=["admin", "viewer"])
def test_pages_render(client, api, user):
    _login(client, api, user=user)
    pages = PAGES + (["/users", "/settings"] if user is ADMIN else [])
    for page in pages:
        resp = client.get(page)
        assert resp.status_code == 200, (page, resp.status_code)


def test_viewer_does_not_see_owner_actions(client, api):
    _login(client, api, user=VIEWER)
    html = client.get("/projects").get_data(as_text=True)
    assert "/projects/7/delete" not in html and "/projects/7/edit" not in html
    html = client.get("/projects/7").get_data(as_text=True)
    assert "Add member" not in html
    html = client.get("/tasks/3").get_data(as_text=True)
    assert "Cancel Task" not in html
    html = client.get("/telegram").get_data(as_text=True)
    assert "telegram/credentials" not in html


def test_refuses_to_start_without_secret_key():
    env = {k: v for k, v in os.environ.items() if k not in ("SECRET_KEY", "DEBUG")}
    result = subprocess.run([sys.executable, "-c", "import frontend.app"], env=env,
                            capture_output=True, text=True,
                            cwd=os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
    assert result.returncode != 0
    assert "SECRET_KEY is not set" in result.stderr
