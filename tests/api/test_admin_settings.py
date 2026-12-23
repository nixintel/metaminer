"""
The admin settings panel over HTTP: values are stored, validated, applied to the
running process and announced; resets go back to .env or the default.

Who may call these routes is checked in test_route_policies.py.
"""
import pytest
from sqlalchemy import select

from app.models.app_setting import AppSetting
from config import settings

pytestmark = pytest.mark.integration

V1 = "/api/v1"


def by_key(panel):
    return {i["key"]: i for i in panel["settings"]}


async def stored(session_factory):
    async with session_factory() as db:
        return {r.key: r for r in (await db.execute(select(AppSetting))).scalars()}


async def test_get_lists_every_section(client, seed):
    r = await client.get(f"{V1}/admin/settings", headers=seed.headers("admin"))
    assert r.status_code == 200
    panel = r.json()
    assert panel["sections"][:3] == ["Crawler", "Proxy", "Extraction"]
    item = by_key(panel)["CRAWLER_DEPTH_LIMIT"]
    assert item["kind"] == "int" and item["source"] in ("default", "env")
    assert item["value"] == settings.CRAWLER_DEPTH_LIMIT


async def test_patch_stores_applies_and_announces(client, seed, stubs, session_factory):
    r = await client.patch(f"{V1}/admin/settings", headers=seed.headers("admin"), json={"values": {
        "CRAWLER_DEPTH_LIMIT": "7", "CRAWLER_ALLOWED_FILE_TYPES": ["pdf", "docx"]}})

    assert r.status_code == 200, r.text
    item = by_key(r.json())["CRAWLER_DEPTH_LIMIT"]
    assert (item["value"], item["source"]) == (7, "panel")
    assert settings.CRAWLER_DEPTH_LIMIT == 7  # this process, at once
    assert settings.CRAWLER_ALLOWED_FILE_TYPES == ["pdf", "docx"]
    rows = await stored(session_factory)
    assert rows["CRAWLER_DEPTH_LIMIT"].value == 7  # stored coerced, not as "7"
    assert rows["CRAWLER_DEPTH_LIMIT"].updated_by_user_id == seed.users["admin"].id
    assert stubs.settings_announced == [True]


async def test_bad_values_are_refused_and_nothing_changes(client, seed, stubs, session_factory):
    before = settings.CRAWLER_DEPTH_LIMIT
    for values, expect in [
        ({"CRAWLER_DEPTH_LIMIT": 5, "PASSWORD_MIN_LENGTH": 4}, "Shortest password: must be at least 8"),
        ({"CRAWLER_DEPTH_LIMIT": "deep"}, "Link depth"),
        ({"CRAWLER_PROXY": "socks5://proxy:1080"}, "SOCKS"),
        ({"RETAINED_STORAGE": "s3"}, "S3_BUCKET"),
        ({"DATABASE_URL": "postgresql://elsewhere"}, "not a setting the panel can change"),
        ({"LOG_LEVEL": "LOUD"}, "must be one of"),
    ]:
        r = await client.patch(f"{V1}/admin/settings", headers=seed.headers("admin"),
                               json={"values": values})
        assert r.status_code == 422, values
        assert expect in r.json()["detail"], r.json()
    assert settings.CRAWLER_DEPTH_LIMIT == before
    assert await stored(session_factory) == {}
    assert stubs.settings_announced == []


async def test_reset_goes_back_to_env_or_default(client, seed, session_factory):
    h = seed.headers("admin")
    original = settings.CRAWLER_DEPTH_LIMIT
    await client.patch(f"{V1}/admin/settings", headers=h, json={"values": {"CRAWLER_DEPTH_LIMIT": 9}})

    r = await client.delete(f"{V1}/admin/settings/CRAWLER_DEPTH_LIMIT", headers=h)

    assert r.status_code == 200
    assert by_key(r.json())["CRAWLER_DEPTH_LIMIT"]["source"] != "panel"
    assert settings.CRAWLER_DEPTH_LIMIT == original
    assert await stored(session_factory) == {}
    assert (await client.delete(f"{V1}/admin/settings/NOPE", headers=h)).status_code == 404


async def test_reset_that_would_break_validation_is_refused(client, seed):
    h = seed.headers("admin")
    r = await client.patch(f"{V1}/admin/settings", headers=h, json={"values": {
        "RETAINED_STORAGE": "s3", "S3_BUCKET": "retained"}})
    assert r.status_code == 200, r.text
    r = await client.delete(f"{V1}/admin/settings/S3_BUCKET", headers=h)
    assert r.status_code == 422
    assert settings.S3_BUCKET == "retained"


async def test_proxy_password_is_never_returned(client, seed):
    h = seed.headers("admin")
    r = await client.patch(f"{V1}/admin/settings", headers=h, json={"values": {
        "CRAWLER_PROXY": "http://user:inline-secret@proxy.example:8080",
        "CRAWLER_PROXY_PASSWORD": "the-secret"}})
    assert r.status_code == 200, r.text
    body = (await client.get(f"{V1}/admin/settings", headers=h)).text
    assert "the-secret" not in body and "inline-secret" not in body
    items = by_key((await client.get(f"{V1}/admin/settings", headers=h)).json())
    assert items["CRAWLER_PROXY_PASSWORD"]["is_set"] is True
    assert items["CRAWLER_PROXY"]["value"] == "http://user:***@proxy.example:8080"
    assert settings.CRAWLER_PROXY_PASSWORD == "the-secret"


async def test_get_applies_what_the_database_holds(client, seed, session_factory):
    # A change made by another API process whose notice never arrived.
    async with session_factory() as db:
        db.add(AppSetting(key="CRAWLER_RETRY_TIMES", value=6))
        await db.commit()
    r = await client.get(f"{V1}/admin/settings", headers=seed.headers("admin"))
    assert by_key(r.json())["CRAWLER_RETRY_TIMES"]["source"] == "panel"
    assert settings.CRAWLER_RETRY_TIMES == 6


async def test_limits_for_the_gui(client, seed):
    await client.patch(f"{V1}/admin/settings", headers=seed.headers("admin"),
                       json={"values": {"UPLOAD_MAX_MB": 42}})
    r = await client.get(f"{V1}/settings/limits", headers=seed.headers("viewer"))
    assert r.json() == {"upload_max_mb": 42}
