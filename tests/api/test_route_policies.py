"""
Every API route declares an access policy, and behaves as it says.

The walk sends each route a valid request as each persona and checks the status:
  anonymous  401 on every non-public route
  outsider   owns another project: 404 on project routes (it can't tell A exists),
             403 on admin routes
  viewer, editor, owner of project A: allowed at or above the route's role, else 403
  admin      allowed everywhere
  agent routes (/agent/v1) take agent or enrolment tokens only: every persona gets 401

"Allowed" means the request got past access control: not 401/403/404, and not 422
(which would mean this test sent a bad request and checked nothing).

A route missing from REQUESTS fails the test, so a new route needs an entry here.
Each request runs inside a checkpoint, so destructive ones don't disturb the rest.
"""
from __future__ import annotations

import pytest
from fastapi.routing import APIRoute, iter_route_contexts

from app.access import ROLE_RANK
from app.auth import POLICIES
from tests.api.conftest import PASSWORD, PERSONAS

pytestmark = pytest.mark.integration

V1 = "/api/v1"


def _route_policies():
    """{(METHOD, path): policy} for every route in the app; None if undeclared."""
    from app.main import app

    def calls(dependant):
        for d in dependant.dependencies:
            yield d.call
            yield from calls(d)

    found = {}
    for rc in iter_route_contexts(app.routes):
        route = rc.original_route
        if not isinstance(route, APIRoute):
            continue
        names = {getattr(c, "metaminer_policy", None) for c in calls(route.dependant)} - {None}
        assert len(names) <= 1, f"{rc.path} declares several policies: {names}"
        name = next(iter(names), None)
        for method in rc.methods:
            found[(method, rc.path)] = name
    return found


# (METHOD, path) -> function(seed) returning httpx request kwargs (path filled in).
# "scoped": a route that names no project and filters its results instead, so an
# outsider is allowed (and test_no_cross_project_leaks checks what it sees).
def REQUESTS(s):
    a = s.a
    u = s.users
    return {
        ("GET", "/healthcheck"): dict(url="/healthcheck", ok_statuses={200, 503}),
        ("POST", f"{V1}/auth/login"): dict(url=f"{V1}/auth/login",
                                           json={"email": "viewer@example.test", "password": PASSWORD}),
        ("POST", f"{V1}/auth/logout"): dict(url=f"{V1}/auth/logout"),
        ("GET", f"{V1}/auth/me"): dict(url=f"{V1}/auth/me"),
        ("POST", f"{V1}/auth/password"): dict(url=f"{V1}/auth/password", json={
            "current_password": PASSWORD, "new_password": "another long passphrase"}),

        ("GET", f"{V1}/users"): dict(url=f"{V1}/users"),
        ("POST", f"{V1}/users"): dict(url=f"{V1}/users", json={
            "email": "new@example.test", "password": "a brand new passphrase"}),
        ("GET", f"{V1}/users/{{user_id}}"): dict(url=f"{V1}/users/{u['viewer'].id}"),
        ("PATCH", f"{V1}/users/{{user_id}}"): dict(url=f"{V1}/users/{u['viewer'].id}",
                                                   json={"is_active": True}),

        ("GET", f"{V1}/admin/settings"): dict(url=f"{V1}/admin/settings"),
        ("PATCH", f"{V1}/admin/settings"): dict(url=f"{V1}/admin/settings",
                                                json={"values": {"CRAWLER_DEPTH_LIMIT": 4}}),
        ("DELETE", f"{V1}/admin/settings/{{key}}"): dict(url=f"{V1}/admin/settings/CRAWLER_DEPTH_LIMIT"),
        ("GET", f"{V1}/settings/limits"): dict(url=f"{V1}/settings/limits"),

        ("POST", f"{V1}/projects"): dict(url=f"{V1}/projects", json={"name": "Charlie"}),
        ("GET", f"{V1}/projects"): dict(url=f"{V1}/projects"),
        ("GET", f"{V1}/projects/{{project_id}}"): dict(url=f"{V1}/projects/{a.id}"),
        ("PATCH", f"{V1}/projects/{{project_id}}"): dict(url=f"{V1}/projects/{a.id}",
                                                         json={"description": "x"}),
        ("DELETE", f"{V1}/projects/{{project_id}}"): dict(url=f"{V1}/projects/{a.id}"),
        ("GET", f"{V1}/projects/{{project_id}}/members"): dict(url=f"{V1}/projects/{a.id}/members"),
        ("POST", f"{V1}/projects/{{project_id}}/members"): dict(
            url=f"{V1}/projects/{a.id}/members", json={"email": "outsider@example.test", "role": "viewer"}),
        ("PATCH", f"{V1}/projects/{{project_id}}/members/{{user_id}}"): dict(
            url=f"{V1}/projects/{a.id}/members/{u['viewer'].id}", json={"role": "editor"}),
        ("DELETE", f"{V1}/projects/{{project_id}}/members/{{user_id}}"): dict(
            url=f"{V1}/projects/{a.id}/members/{u['viewer'].id}"),
        ("POST", f"{V1}/projects/{{project_id}}/transfer"): dict(
            url=f"{V1}/projects/{a.id}/transfer", json={"user_id": u["editor"].id}),

        ("POST", f"{V1}/submissions/manual"): lambda stubs: dict(
            url=f"{V1}/submissions/manual",
            json={"project_id": a.id, "paths": [str(stubs.manual_root / "file.txt")]}),
        ("POST", f"{V1}/submissions/upload"): dict(
            url=f"{V1}/submissions/upload", data={"project_id": str(a.id)},
            files=[("files", ("doc.txt", b"hello", "text/plain"))]),
        ("POST", f"{V1}/crawl"): dict(url=f"{V1}/crawl", json={
            "project_id": a.id, "urls": ["https://example.com/"]}),

        ("GET", f"{V1}/tasks/summary"): dict(url=f"{V1}/tasks/summary", params={"project_id": a.id}),
        ("GET", f"{V1}/tasks"): dict(url=f"{V1}/tasks", params={"project_id": a.id}),
        ("GET", f"{V1}/tasks/{{task_id}}"): dict(url=f"{V1}/tasks/{a.task.id}"),
        ("DELETE", f"{V1}/tasks/{{task_id}}"): dict(url=f"{V1}/tasks/{a.task.id}"),

        ("GET", f"{V1}/metadata"): dict(url=f"{V1}/metadata", params={"project_id": a.id}),
        ("POST", f"{V1}/metadata/query"): dict(url=f"{V1}/metadata/query", json={}, scoped=True),
        ("POST", f"{V1}/metadata/bulk-delete"): dict(url=f"{V1}/metadata/bulk-delete",
                                                     json={"ids": [a.record.id]}),
        ("GET", f"{V1}/metadata/{{metadata_id}}"): dict(url=f"{V1}/metadata/{a.record.id}"),
        ("DELETE", f"{V1}/metadata/{{metadata_id}}"): dict(url=f"{V1}/metadata/{a.record.id}"),
        ("PATCH", f"{V1}/metadata/{{metadata_id}}"): dict(url=f"{V1}/metadata/{a.record.id}",
                                                          json={"interesting": True}),

        ("GET", f"{V1}/logs"): dict(url=f"{V1}/logs", params={"task_id": a.task.id}),

        ("POST", f"{V1}/scheduled-crawls"): dict(url=f"{V1}/scheduled-crawls", json={
            "project_id": a.id, "urls": ["https://example.com/"], "frequency_seconds": 86400}),
        ("GET", f"{V1}/scheduled-crawls"): dict(url=f"{V1}/scheduled-crawls",
                                                params={"project_id": a.id}),
        ("GET", f"{V1}/scheduled-crawls/{{schedule_id}}"): dict(
            url=f"{V1}/scheduled-crawls/{a.schedule.id}"),
        ("PATCH", f"{V1}/scheduled-crawls/{{schedule_id}}"): dict(
            url=f"{V1}/scheduled-crawls/{a.schedule.id}", json={"is_active": False}),
        ("DELETE", f"{V1}/scheduled-crawls/{{schedule_id}}"): dict(
            url=f"{V1}/scheduled-crawls/{a.schedule.id}"),

        ("POST", f"{V1}/telegram/scrape"): dict(url=f"{V1}/telegram/scrape",
                                                json={"project_id": a.id, "channel": "@example"}),
        ("GET", f"{V1}/telegram/scrape"): dict(url=f"{V1}/telegram/scrape", params={"project_id": a.id}),
        ("GET", f"{V1}/telegram/scrape/{{task_id}}"): dict(
            url=f"{V1}/telegram/scrape/{a.telegram_task.id}"),
        ("DELETE", f"{V1}/telegram/scrape/{{task_id}}"): dict(
            url=f"{V1}/telegram/scrape/{a.telegram_task.id}"),
        ("GET", f"{V1}/telegram/status"): dict(url=f"{V1}/telegram/status"),
        ("POST", f"{V1}/telegram/credentials"): dict(url=f"{V1}/telegram/credentials",
                                                     json={"api_id": 1, "api_hash": "x"}),
        ("DELETE", f"{V1}/telegram/credentials"): dict(url=f"{V1}/telegram/credentials"),
        ("POST", f"{V1}/telegram/auth/start"): dict(url=f"{V1}/telegram/auth/start",
                                                    json={"phone": "+447700900000"}),
        ("POST", f"{V1}/telegram/auth/verify"): dict(url=f"{V1}/telegram/auth/verify",
                                                     json={"phone": "+447700900000", "code": "1"}),
        ("POST", f"{V1}/telegram/scheduled"): dict(url=f"{V1}/telegram/scheduled", json={
            "project_id": a.id, "channel": "@example", "frequency_seconds": 86400}),
        ("GET", f"{V1}/telegram/scheduled"): dict(url=f"{V1}/telegram/scheduled",
                                                  params={"project_id": a.id}),
        ("GET", f"{V1}/telegram/scheduled/{{schedule_id}}"): dict(
            url=f"{V1}/telegram/scheduled/{a.telegram_schedule.id}"),
        ("PATCH", f"{V1}/telegram/scheduled/{{schedule_id}}"): dict(
            url=f"{V1}/telegram/scheduled/{a.telegram_schedule.id}", json={"is_active": False}),
        ("DELETE", f"{V1}/telegram/scheduled/{{schedule_id}}"): dict(
            url=f"{V1}/telegram/scheduled/{a.telegram_schedule.id}"),

        ("POST", f"{V1}/filters"): dict(url=f"{V1}/filters", json={
            "name": "new", "filter_type": "keyword", "value": "y", "project_id": a.id}),
        ("GET", f"{V1}/filters"): dict(url=f"{V1}/filters", params={"project_id": a.id}),
        ("GET", f"{V1}/filters/{{filter_id}}"): dict(url=f"{V1}/filters/{a.filter.id}"),
        ("PATCH", f"{V1}/filters/{{filter_id}}"): dict(url=f"{V1}/filters/{a.filter.id}",
                                                       json={"is_active": False}),
        ("DELETE", f"{V1}/filters/{{filter_id}}"): dict(url=f"{V1}/filters/{a.filter.id}"),
        ("POST", f"{V1}/filters/{{filter_id}}/backfill"): dict(
            url=f"{V1}/filters/{a.filter.id}/backfill", json={"project_id": a.id}),

        ("POST", f"{V1}/filter-groups"): dict(url=f"{V1}/filter-groups", json={
            "name": "new", "project_id": a.id, "filter_ids": [a.filter.id]}),
        ("GET", f"{V1}/filter-groups"): dict(url=f"{V1}/filter-groups", params={"project_id": a.id}),
        ("GET", f"{V1}/filter-groups/{{group_id}}"): dict(url=f"{V1}/filter-groups/{a.group.id}"),
        ("PATCH", f"{V1}/filter-groups/{{group_id}}"): dict(url=f"{V1}/filter-groups/{a.group.id}",
                                                            json={"is_active": False}),
        ("DELETE", f"{V1}/filter-groups/{{group_id}}"): dict(url=f"{V1}/filter-groups/{a.group.id}"),
        ("POST", f"{V1}/filter-groups/{{group_id}}/backfill"): dict(
            url=f"{V1}/filter-groups/{a.group.id}/backfill", json={"project_id": a.id}),

        ("POST", f"{AG}/register"): dict(url=f"{AG}/register", json={}),
        ("POST", f"{AG}/jobs/claim"): dict(url=f"{AG}/jobs/claim"),
        ("POST", f"{AG}/jobs/{{job_id}}/heartbeat"): dict(url=f"{AG}/jobs/1/heartbeat", json=LEASE),
        ("POST", f"{AG}/jobs/{{job_id}}/results"): dict(url=f"{AG}/jobs/1/results", json=LEASE),
        ("POST", f"{AG}/jobs/{{job_id}}/upload-url"): dict(url=f"{AG}/jobs/1/upload-url", json=LEASE),
        ("PUT", f"{AG}/jobs/{{job_id}}/uploads/{{upload_id}}"): dict(
            url=f"{AG}/jobs/1/uploads/x", params=LEASE, content=b"x"),
        ("POST", f"{AG}/jobs/{{job_id}}/logs"): dict(url=f"{AG}/jobs/1/logs", json=LEASE),
        ("POST", f"{AG}/jobs/{{job_id}}/complete"): dict(url=f"{AG}/jobs/1/complete", json=LEASE),
        ("POST", f"{AG}/jobs/{{job_id}}/fail"): dict(url=f"{AG}/jobs/1/fail", json=LEASE),
        ("POST", f"{AG}/jobs/{{job_id}}/release"): dict(url=f"{AG}/jobs/1/release", json=LEASE),
    }


AG = "/agent/v1"
LEASE = {"lease_id": "x"}


def expected(policy: str, persona: str, scoped: bool) -> int | str:
    """'allow', or the status the persona should get."""
    if policy == "public":
        return "allow"
    if policy.startswith("agent"):
        return 401
    if persona == "anonymous":
        return 401
    if policy == "authenticated" or persona == "admin":
        return "allow"
    if policy == "admin":
        return 403
    minimum = policy.split(":", 1)[1]
    if persona == "outsider":
        return "allow" if scoped else 404
    return "allow" if ROLE_RANK[persona] >= ROLE_RANK[minimum] else 403


DENIED_ANYWAY = {401, 403, 404, 422}


def test_every_route_declares_a_known_policy():
    policies = _route_policies()
    assert len(policies) > 50
    missing = sorted(k for k, v in policies.items() if v is None)
    assert not missing, f"routes without a policy: {missing}"
    unknown = sorted(k for k, v in policies.items() if v not in POLICIES)
    assert not unknown, f"routes with an unknown policy: {unknown}"


async def test_every_route_enforces_its_policy(client, seed, stubs, checkpoint):
    policies = _route_policies()
    requests = REQUESTS(seed)
    assert set(requests) == set(policies), (
        f"routes without a request in REQUESTS: {sorted(set(policies) - set(requests))}; "
        f"stale entries: {sorted(set(requests) - set(policies))}")

    failures = []
    for (method, path), policy in sorted(policies.items(), key=lambda kv: kv[0][::-1]):
        spec = requests[(method, path)]
        spec = dict(spec(stubs) if callable(spec) else spec)
        scoped = spec.pop("scoped", False)
        ok_statuses = spec.pop("ok_statuses", None)
        # A public route answers everyone alike; one anonymous request is enough
        # (and keeps the healthcheck's real DB/Redis probes to one).
        for persona in (("anonymous",) if policy == "public" else PERSONAS):
            want = expected(policy, persona, scoped)
            async with checkpoint():
                try:
                    resp = await client.request(method, headers=seed.headers(persona), **spec)
                    got = resp.status_code
                except Exception as exc:  # noqa: BLE001 - report every route, not the first
                    failures.append(f"{method} {path} as {persona}: raised {exc!r}")
                    continue
            if want == "allow":
                good = got in ok_statuses if ok_statuses else (got < 500 and got not in DENIED_ANYWAY)
            else:
                good = got == want
            if not good:
                detail = resp.text[:200].replace("\n", " ")
                failures.append(f"{method} {path} [{policy}] as {persona}: "
                                f"expected {want}, got {got}: {detail}")
    assert not failures, "\n" + "\n".join(failures)


# ── Cross-project isolation ───────────────────────────────────────────────────

def _collect(obj, keys, out=None):
    """Every value under any of `keys`, anywhere in a JSON document."""
    out = set() if out is None else out
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in keys and isinstance(v, int):
                out.add((k, v))
            _collect(v, keys, out)
    elif isinstance(obj, list):
        for v in obj:
            _collect(v, keys, out)
    return out


LIST_ROUTES = [
    ("GET", f"{V1}/projects", {}),
    ("GET", f"{V1}/tasks", {}),
    ("GET", f"{V1}/tasks/summary", {}),
    ("GET", f"{V1}/metadata", {}),
    ("POST", f"{V1}/metadata/query", {"json": {}}),
    ("GET", f"{V1}/logs", {}),
    ("GET", f"{V1}/scheduled-crawls", {}),
    ("GET", f"{V1}/telegram/scrape", {}),
    ("GET", f"{V1}/telegram/scheduled", {}),
    ("GET", f"{V1}/filters", {}),
    ("GET", f"{V1}/filter-groups", {}),
]


async def test_no_cross_project_leaks(client, seed):
    """Lists and searches without a project filter show only the user's projects."""
    a, b = seed.a, seed.b
    a_ids = {("project_id", a.id), ("task_id", a.task.id), ("task_id", a.other_task.id),
             ("task_id", a.telegram_task.id), ("submission_id", a.submission.id)}
    for method, url, extra in LIST_ROUTES:
        resp = await client.request(method, url, headers=seed.headers("outsider"), **extra)
        assert resp.status_code == 200, (url, resp.text)
        body = resp.json()
        seen = _collect(body, {"project_id", "task_id", "submission_id"})
        assert not seen & a_ids, f"{method} {url} leaks project A: {seen & a_ids}"
        if url.endswith("/projects"):
            assert {p["id"] for p in body} == {b.id}

    # Searching by an author that only exists in A finds nothing.
    resp = await client.get(f"{V1}/metadata", params={"author": "Alpha"},
                            headers=seed.headers("outsider"))
    assert resp.status_code == 200
    assert not _collect(resp.json(), {"project_id"}) & a_ids

    # The outsider does see its own data, so the checks above aren't vacuous.
    resp = await client.get(f"{V1}/metadata", headers=seed.headers("outsider"))
    assert ("project_id", b.id) in _collect(resp.json(), {"project_id"})


async def test_bulk_delete_is_all_or_nothing_across_projects(client, seed, session_factory):
    a, b = seed.a, seed.b
    resp = await client.post(f"{V1}/metadata/bulk-delete", headers=seed.headers("outsider"),
                             json={"ids": [b.record.id, a.record.id]})
    assert resp.status_code == 404
    # The outsider's own record survived the refused request.
    resp = await client.get(f"{V1}/metadata/{b.record.id}", headers=seed.headers("outsider"))
    assert resp.status_code == 200


async def test_editor_deletes_only_metadata_they_obtained(client, seed):
    a = seed.a
    editor = seed.headers("editor")

    resp = await client.delete(f"{V1}/metadata/{a.other_record.id}", headers=editor)
    assert resp.status_code == 403
    resp = await client.post(f"{V1}/metadata/bulk-delete", headers=editor,
                             json={"ids": [a.record.id, a.other_record.id]})
    assert resp.status_code == 403
    # All or nothing: the editor's own record wasn't deleted either.
    resp = await client.get(f"{V1}/metadata/{a.record.id}", headers=editor)
    assert resp.status_code == 200

    resp = await client.delete(f"{V1}/metadata/{a.record.id}", headers=editor)
    assert resp.status_code == 204
    resp = await client.delete(f"{V1}/metadata/{a.other_record.id}", headers=seed.headers("owner"))
    assert resp.status_code == 204


async def test_login_issues_a_working_token(client, seed):
    resp = await client.post(f"{V1}/auth/login",
                             json={"email": "Viewer@Example.test", "password": PASSWORD})
    assert resp.status_code == 200
    token = resp.json()["token"]
    resp = await client.get(f"{V1}/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200
    assert resp.json()["email"] == "viewer@example.test"

    resp = await client.post(f"{V1}/auth/logout", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code in (200, 204)
    resp = await client.get(f"{V1}/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 401


async def test_wrong_password_is_401(client, seed):
    resp = await client.post(f"{V1}/auth/login",
                             json={"email": "viewer@example.test", "password": "wrong"})
    assert resp.status_code == 401
