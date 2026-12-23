"""The GUI's admin settings page, with the API faked (see test_gui_auth.py)."""
import io

import pytest

from tests.frontend.test_gui_auth import (  # noqa: F401  (fixtures)
    ADMIN, VIEWER, _csrf, _login, api, client, gui, settings_panel,
)

pytestmark = pytest.mark.unit


def _form(panel, section):
    """The form a browser would send for a section, unchanged."""
    data = {}
    for item in panel["settings"]:
        if item["section"] != section:
            continue
        kind, value = item["kind"], item["value"]
        if kind == "bool":
            if value:
                data[item["key"]] = "on"
        elif kind == "secret":
            data[item["key"]] = ""
        elif kind == "list_str":
            data[item["key"]] = ", ".join(value)
        elif kind == "list_int":
            data[item["key"]] = ", ".join(map(str, value))
        else:
            data[item["key"]] = str(value)
    return data


def _patches(api):
    return [c[3]["json"]["values"] for c in api.calls if c[0] == "PATCH" and c[1] == "/admin/settings"]


def test_page_shows_sections_sources_and_hides_secrets(client, api):
    api.extra["/admin/settings"] = settings_panel({"CRAWLER_DEPTH_LIMIT": 5})
    _login(client, api)
    html = client.get("/settings").get_data(as_text=True)
    for section in ("Crawler", "Proxy", "Extraction", "Retention", "Telegram", "Accounts", "Logs"):
        assert f'id="{section}"' in html
    assert "/settings/reset/CRAWLER_DEPTH_LIMIT" in html  # panel values can be reset
    assert "/settings/reset/CRAWLER_RETRY_TIMES" not in html
    assert 'type="password" id="s-CRAWLER_PROXY_PASSWORD"' in html


def test_unchanged_section_sends_nothing(client, api):
    _login(client, api)
    panel = settings_panel()
    for section in panel["sections"]:
        data = {**_form(panel, section), "csrf_token": _csrf(client, "/settings")}
        resp = client.post(f"/settings/section/{section}", data=data)
        assert resp.status_code == 302
    assert _patches(api) == []


def test_only_changed_values_are_sent_with_types(client, api):
    _login(client, api)
    panel = settings_panel()
    data = _form(panel, "Crawler")
    data["CRAWLER_DEPTH_LIMIT"] = "9"
    data.pop("CRAWLER_ROBOTSTXT_OBEY", None)  # unticked switch
    data["CRAWLER_ALLOWED_FILE_TYPES"] = "pdf,\ndocx , xlsx"
    data["CRAWLER_RETRY_HTTP_CODES"] = "500, 503"
    data["csrf_token"] = _csrf(client, "/settings")

    client.post("/settings/section/Crawler", data=data)

    assert _patches(api) == [{
        "CRAWLER_DEPTH_LIMIT": 9, "CRAWLER_ROBOTSTXT_OBEY": False,
        "CRAWLER_ALLOWED_FILE_TYPES": ["pdf", "docx", "xlsx"], "CRAWLER_RETRY_HTTP_CODES": [500, 503],
    }]


def test_empty_secret_keeps_the_stored_one(client, api):
    _login(client, api)
    panel = settings_panel()
    data = {**_form(panel, "Proxy"), "csrf_token": _csrf(client, "/settings")}
    client.post("/settings/section/Proxy", data=data)
    data["CRAWLER_PROXY_PASSWORD"] = "s3cret"
    client.post("/settings/section/Proxy", data=data)
    assert _patches(api) == [{"CRAWLER_PROXY_PASSWORD": "s3cret"}]


def test_not_a_number_is_caught_before_the_api(client, api):
    _login(client, api)
    data = {**_form(settings_panel(), "Crawler"), "CRAWLER_DEPTH_LIMIT": "deep",
            "csrf_token": _csrf(client, "/settings")}
    resp = client.post("/settings/section/Crawler", data=data, follow_redirects=True)
    assert "Not a number: Link depth" in resp.get_data(as_text=True)
    assert _patches(api) == []


def test_api_refusal_is_shown(client, api):
    _login(client, api)
    api.status[("PATCH", "/admin/settings")] = 422
    data = {**_form(settings_panel(), "Accounts"), "PASSWORD_MIN_LENGTH": "4",
            "csrf_token": _csrf(client, "/settings")}
    resp = client.post("/settings/section/Accounts", data=data, follow_redirects=True)
    assert "API error: nope" in resp.get_data(as_text=True)


def test_restart_settings_say_so(client, api):
    _login(client, api)
    data = {**_form(settings_panel(), "Logs"), "LOG_LEVEL": "DEBUG",
            "csrf_token": _csrf(client, "/settings")}
    resp = client.post("/settings/section/Logs", data=data, follow_redirects=True)
    assert "Restart the services for these to take effect: Log level." in resp.get_data(as_text=True)


def test_reset(client, api):
    _login(client, api)
    client.post("/settings/reset/CRAWLER_DEPTH_LIMIT", data={"csrf_token": _csrf(client, "/settings")})
    assert ("DELETE", "/admin/settings/CRAWLER_DEPTH_LIMIT") in [(c[0], c[1]) for c in api.calls]


def test_viewer_cannot_save_or_reset(client, api):
    _login(client, api, user=VIEWER)
    token = _csrf(client, "/account")
    assert client.post("/settings/section/Crawler", data={"csrf_token": token}).status_code == 403
    assert client.post("/settings/reset/CRAWLER_DEPTH_LIMIT", data={"csrf_token": token}).status_code == 403
    assert not [c for c in api.calls if "/admin/settings" in c[1]]


def test_upload_limit_comes_from_the_panel(client, api, gui):
    gui._limits_cache.update(at=0.0, upload_max_mb=None)
    api.extra["/settings/limits"] = {"upload_max_mb": 1}
    _login(client, api)
    resp = client.post("/submit/manual", data={
        "project_id": "7", "csrf_token": _csrf(client, "/submit/manual"),
        "files": [(io.BytesIO(b"x" * (2 * 1024 * 1024)), "big.pdf")],
    }, content_type="multipart/form-data")
    assert resp.status_code == 413
    gui._limits_cache.update(at=0.0, upload_max_mb=None)
