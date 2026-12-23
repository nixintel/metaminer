import csv
import io
import json
import logging
import os
import re
import threading
import time
from urllib.parse import urlencode, urlsplit

import httpx
from flask import (Flask, Response, abort, flash, g, redirect, render_template, request,
                   session, url_for)
from flask_wtf.csrf import CSRFProtect

from frontend import api_client

logger = logging.getLogger("metaminer.frontend")


def _env_bool(name, default=False):
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


DEBUG = _env_bool("DEBUG")

app = Flask(__name__)
_secret = os.environ.get("SECRET_KEY", "")
if not _secret:
    if not DEBUG:
        raise RuntimeError(
            "SECRET_KEY is not set. It signs the GUI's session cookie, which holds the "
            "API session token. Set it in .env, e.g. SECRET_KEY=$(python -c "
            "'import secrets; print(secrets.token_urlsafe(32))'). "
            "(DEBUG=true allows a throwaway key for development.)")
    import secrets
    _secret = secrets.token_urlsafe(32)
    logger.warning("SECRET_KEY not set; using a random key (DEBUG). Sessions end on restart.")
app.secret_key = _secret
app.config.update(
    MAX_CONTENT_LENGTH=int(os.environ.get("UPLOAD_MAX_MB", "500")) * 1024 * 1024,
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    # Set SESSION_COOKIE_SECURE=true when the GUI is served over HTTPS.
    SESSION_COOKIE_SECURE=_env_bool("SESSION_COOKIE_SECURE"),
    WTF_CSRF_TIME_LIMIT=None,  # the token lives as long as the session
)
csrf = CSRFProtect(app)


# ── Login ─────────────────────────────────────────────────────────────────────

class LoginLimiter:
    """Failed GUI logins per client IP, in memory (per process).

    The API also locks an email after repeated failures; this limits one address
    guessing across many emails. Behind a reverse proxy every client shares the
    proxy's IP, so set TRUST_PROXY_HEADERS=true there to use X-Forwarded-For.
    """

    def __init__(self, max_failures, window_seconds):
        self.max_failures = max_failures
        self.window = window_seconds
        self._failures: dict[str, list[float]] = {}
        self._lock = threading.Lock()

    def _recent(self, ip, now):
        times = [t for t in self._failures.get(ip, []) if now - t < self.window]
        if times:
            self._failures[ip] = times
        else:
            self._failures.pop(ip, None)
        return times

    def is_locked(self, ip):
        with self._lock:
            return len(self._recent(ip, time.monotonic())) >= self.max_failures

    def record_failure(self, ip):
        with self._lock:
            now = time.monotonic()
            self._failures[ip] = self._recent(ip, now) + [now]

    def clear(self, ip):
        with self._lock:
            self._failures.pop(ip, None)


login_limiter = LoginLimiter(
    max_failures=int(os.environ.get("GUI_LOGIN_MAX_FAILURES", "20")),
    window_seconds=int(os.environ.get("GUI_LOGIN_WINDOW_MINUTES", "15")) * 60,
)

if _env_bool("TRUST_PROXY_HEADERS"):
    from werkzeug.middleware.proxy_fix import ProxyFix
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)

# Endpoints reachable without logging in.
_PUBLIC_ENDPOINTS = {"login", "login_post", "healthcheck", "static"}


def _is_htmx():
    return request.headers.get("HX-Request") == "true"


def _to_login():
    """Redirect to the login page, coming back here afterwards (GET only)."""
    nxt = request.full_path.rstrip("?") if request.method == "GET" and not _is_htmx() else None
    target = url_for("login", next=nxt) if nxt else url_for("login")
    if _is_htmx():
        # HTMX would swap a redirect's page into the fragment; send the whole page instead.
        return Response(status=204, headers={"HX-Redirect": target})
    return redirect(target)


def _safe_next(target):
    """Only follow same-site relative paths after login."""
    if not target:
        return None
    parts = urlsplit(target)
    if parts.scheme or parts.netloc or not target.startswith("/") or target.startswith("//"):
        return None
    return target


@app.before_request
def _require_login():
    if request.endpoint in _PUBLIC_ENDPOINTS:
        return None
    if not session.get(api_client.TOKEN_KEY):
        return _to_login()
    g.user = session.get("user") or {}
    return None


@app.after_request
def _session_ended(response):
    # The API refused the token (expired, revoked or the user was deactivated).
    if g.get("api_logged_out"):
        session.clear()
        flash("Your session has ended. Please log in again.", "error")
        return _to_login()
    return response


@app.context_processor
def _auth_context():
    user = g.get("user") or {}
    return {
        "current_user": user,
        "is_admin": user.get("role") == "admin",
        "can_edit": _can_edit,
        "project_role": _project_role,
    }


_ROLE_RANK = {"viewer": 1, "editor": 2, "owner": 3, "admin": 4}


def _project_roles():
    """{project_id: my_role} for the logged-in user, once per request."""
    if "project_roles" not in g:
        g.project_roles = {p["id"]: p.get("my_role") for p in _projects()}
    return g.project_roles


def _project_role(project_id):
    if (g.get("user") or {}).get("role") == "admin":
        return "admin"
    return _project_roles().get(project_id)


def _can_edit(project_id, minimum="editor"):
    """Whether to show an action needing `minimum` on the project. The API decides;
    this only hides buttons that would be refused. A None project means a global
    filter or group, which only admins change."""
    if project_id is None:
        return (g.get("user") or {}).get("role") == "admin"
    return _ROLE_RANK.get(_project_role(project_id), 0) >= _ROLE_RANK[minimum]


def _require_admin_page():
    if (g.get("user") or {}).get("role") != "admin":
        abort(403)


@app.get("/login")
def login():
    if session.get(api_client.TOKEN_KEY):
        return redirect(url_for("dashboard"))
    return render_template("auth/login.html", next=_safe_next(request.args.get("next")))


@app.post("/login")
def login_post():
    ip = request.remote_addr or "unknown"
    email = request.form.get("email", "").strip()
    password = request.form.get("password", "")
    nxt = _safe_next(request.form.get("next"))
    if login_limiter.is_locked(ip):
        flash("Too many failed logins from this address. Try again later.", "error")
        return render_template("auth/login.html", next=nxt, email=email), 429
    try:
        result = api_client.login(email, password)
    except api_client.LoginFailed as e:
        if e.status_code == 401:
            login_limiter.record_failure(ip)
        flash(e.detail, "error")
        return render_template("auth/login.html", next=nxt, email=email), e.status_code
    except Exception as e:
        flash(_api_error(e, "log in"), "error")
        return render_template("auth/login.html", next=nxt, email=email), 502
    login_limiter.clear(ip)
    session.clear()  # new session on login: no fixation
    session.permanent = False
    session[api_client.TOKEN_KEY] = result["token"]
    user = result["user"]
    session["user"] = {"id": user["id"], "email": user["email"], "role": user["role"]}
    return redirect(nxt or url_for("dashboard"))


@app.post("/logout")
def logout():
    try:
        api_client.logout()
    except Exception:
        pass  # the session is cleared here either way
    g.pop("api_logged_out", None)
    session.clear()
    flash("Logged out.", "success")
    return redirect(url_for("login"))


@app.get("/account")
def account():
    return render_template("auth/account.html")


@app.post("/account/password")
def account_password():
    current = request.form.get("current_password", "")
    new = request.form.get("new_password", "")
    if new != request.form.get("confirm_password", ""):
        flash("The new passwords don't match.", "error")
        return redirect(url_for("account"))
    try:
        api_client.change_password(current, new)
        flash("Password changed. Other sessions have been logged out.", "success")
    except Exception as e:
        flash(_api_error(e, "change password"), "error")
    return redirect(url_for("account"))


# ── Users (admin) ─────────────────────────────────────────────────────────────

@app.get("/users")
def users_list():
    _require_admin_page()
    users = []
    try:
        users = api_client.list_users()
    except Exception as e:
        flash(_api_error(e, "load users"), "error")
    return render_template("users/list.html", users=users)


@app.post("/users/new")
def user_create():
    _require_admin_page()
    try:
        u = api_client.create_user(request.form.get("email", "").strip(),
                                   request.form.get("password", ""),
                                   request.form.get("role", "user"))
        flash(f"User {u['email']} created.", "success")
    except Exception as e:
        flash(_api_error(e, "create user"), "error")
    return redirect(url_for("users_list"))


@app.post("/users/<int:uid>/update")
def user_update(uid):
    _require_admin_page()
    changes = {}
    if request.form.get("role") in ("admin", "user"):
        changes["role"] = request.form["role"]
    if request.form.get("is_active") in ("true", "false"):
        changes["is_active"] = request.form["is_active"] == "true"
    if request.form.get("password"):
        changes["password"] = request.form["password"]
    try:
        api_client.update_user(uid, **changes)
        flash("User updated.", "success")
    except Exception as e:
        flash(_api_error(e, "update user"), "error")
    return redirect(url_for("users_list"))


# ── Settings (admin) ──────────────────────────────────────────────────────────

def _parse_setting(item, form):
    """The value the form sent for one setting, or raise ValueError."""
    raw = form.get(item["key"])
    kind = item["kind"]
    if kind == "bool":
        return raw == "on"
    raw = (raw or "").strip()
    if kind == "int":
        return int(raw)
    if kind == "float":
        return float(raw)
    if kind in ("list_str", "list_int"):
        parts = [p.strip() for p in re.split(r"[,\n]", raw) if p.strip()]
        return [int(p) for p in parts] if kind == "list_int" else parts
    return raw


@app.get("/settings")
def settings_page():
    _require_admin_page()
    panel = {"sections": [], "settings": []}
    try:
        panel = api_client.get_settings()
    except Exception as e:
        flash(_api_error(e, "load settings"), "error")
    by_section = {s: [i for i in panel["settings"] if i["section"] == s] for s in panel["sections"]}
    return render_template("settings/index.html", sections=by_section)


@app.post("/settings/section/<section>")
def settings_save(section):
    """Send only the values that changed, so untouched settings keep their source."""
    _require_admin_page()
    try:
        items = [i for i in api_client.get_settings()["settings"] if i["section"] == section]
    except Exception as e:
        flash(_api_error(e, "load settings"), "error")
        return redirect(url_for("settings_page"))
    changes, bad = {}, []
    for item in items:
        if item["kind"] == "secret":
            if request.form.get(item["key"]):  # empty: keep the stored secret
                changes[item["key"]] = request.form[item["key"]]
            continue
        try:
            value = _parse_setting(item, request.form)
        except ValueError:
            bad.append(item["label"])
            continue
        if value != item["value"]:
            changes[item["key"]] = value
    if bad:
        flash("Not a number: " + ", ".join(bad), "error")
        return redirect(url_for("settings_page", _anchor=section))
    if not changes:
        flash("No changes.", "success")
        return redirect(url_for("settings_page", _anchor=section))
    try:
        api_client.update_settings(changes)
        restart = [i["label"] for i in items if i["key"] in changes and i["restart"]]
        msg = f"{section} settings saved."
        if restart:
            msg += " Restart the services for these to take effect: " + ", ".join(restart) + "."
        flash(msg, "success")
    except Exception as e:
        flash(_api_error(e, "save settings"), "error")
    return redirect(url_for("settings_page", _anchor=section))


@app.post("/settings/reset/<key>")
def settings_reset(key):
    _require_admin_page()
    try:
        api_client.reset_setting(key)
        flash("Setting reset.", "success")
    except Exception as e:
        flash(_api_error(e, "reset the setting"), "error")
    return redirect(url_for("settings_page", _anchor=request.form.get("section", "")))


def _api_error(e: Exception, action: str = "complete this action") -> str:
    if isinstance(e, httpx.HTTPStatusError):
        try:
            detail = e.response.json().get("detail", str(e))
        except Exception:
            detail = str(e)
        if not isinstance(detail, str):  # FastAPI validation errors are a list
            detail = "; ".join(str(d.get("msg", d)) if isinstance(d, dict) else str(d)
                               for d in detail)
        return f"API error: {detail}"
    return f"Could not {action}: {e}"


def _projects(min_role=None):
    try:
        projects = api_client.list_projects()
    except Exception:
        return []
    if min_role:
        is_admin = (g.get("user") or {}).get("role") == "admin"
        projects = [p for p in projects
                    if is_admin or _ROLE_RANK.get(p.get("my_role"), 0) >= _ROLE_RANK[min_role]]
    return projects


def _filters():
    try:
        return api_client.list_filters()
    except Exception:
        return []


def _filter_groups():
    try:
        return api_client.list_filter_groups()
    except Exception:
        return []


# Strip path-illegal/control characters but KEEP Unicode (e.g. Cyrillic) and the extension.
# (werkzeug.secure_filename is ASCII-only — it deletes non-Latin names entirely, which both
# loses the real filename and can drop the extension.)
_UNSAFE_FILENAME_CHARS = re.compile(r'[\x00-\x1f<>:"/\\|?*]')


def _safe_upload_name(filename: str) -> str:
    # Folder uploads send a relative path as the filename — keep just the basename.
    name = (filename or "").replace("\\", "/").split("/")[-1]
    name = _UNSAFE_FILENAME_CHARS.sub("_", name).strip().strip(".")
    return name or "upload"


# ── CSV export helpers ──────────────────────────────────────────────────────

# Core columns, in export order. id / project_name / source_url lead; the rest
# of the promoted metadata fields follow. Flattened exiftool columns are appended
# after these by _records_to_csv().
CORE_CSV_FIELDS = [
    "id", "project_name", "source_url", "interesting", "interesting_reason",
    "file_name", "file_type", "mime_type", "file_size",
    "author", "title", "creator_tool", "producer", "pdf_version",
    "create_date", "modify_date", "extracted_at", "submission_mode",
]

# Backend caps limit at 500; we page through with offset to export everything.
_EXPORT_PAGE_SIZE = 500
_EXPORT_MAX_PAGES = 200  # safety guard (~100k rows) — logged, never silent


def _flatten_json(obj, prefix=""):
    """Recursively flatten a nested exiftool dict into {Group:Key: value}.

    Grouped output ({"PDF": {"Author": …}}) becomes "PDF:Author"; flat output
    ({"Author": …}) stays "Author". Lists are JSON-encoded so each field stays a
    single column.
    """
    out = {}
    if not isinstance(obj, dict):
        return out
    for k, v in obj.items():
        key = f"{prefix}:{k}" if prefix else str(k)
        if isinstance(v, dict):
            out.update(_flatten_json(v, key))
        elif isinstance(v, list):
            out[key] = json.dumps(v, ensure_ascii=False)
        else:
            out[key] = v
    return out


def _records_to_csv(records) -> str:
    """Build a CSV string from metadata records.

    Columns: CORE_CSV_FIELDS, then every flattened exiftool field (union across
    all rows, sorted). A record whose raw_json failed to parse upstream (arrives
    as a string instead of a dict) is flagged in an `exif_parse_error` column
    rather than having its exif data silently dropped.
    """
    flattened = []      # one flattened-exif dict per record, parallel to `records`
    exif_keys = set()
    for r in records:
        raw = r.get("raw_json")
        if isinstance(raw, dict):
            flat = _flatten_json(raw)
        elif isinstance(raw, str) and raw.strip():
            flat = {"exif_parse_error": "raw_json could not be parsed by the backend"}
        else:
            flat = {}
        flattened.append(flat)
        exif_keys.update(flat.keys())

    has_error_col = "exif_parse_error" in exif_keys
    error_col = ["exif_parse_error"] if has_error_col else []
    # Exclude core names defensively so DictWriter never sees a duplicate column.
    exif_cols = sorted(
        k for k in exif_keys
        if k != "exif_parse_error" and k not in CORE_CSV_FIELDS
    )
    fieldnames = CORE_CSV_FIELDS + error_col + exif_cols

    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for r, flat in zip(records, flattened):
        row = {f: r.get(f, "") for f in CORE_CSV_FIELDS}
        row.update({k: ("" if v is None else v) for k, v in flat.items()})
        writer.writerow(row)
    return output.getvalue()


def _paginate(fetch_page):
    """Fetch every matching row by paging through the backend.

    `fetch_page(offset, limit)` returns a list of records. Stops once a page comes
    back shorter than the page size. Bounded by _EXPORT_MAX_PAGES; if the cap is
    hit a warning is logged so truncation is never silent.
    """
    records = []
    offset = 0
    for _ in range(_EXPORT_MAX_PAGES):
        batch = fetch_page(offset, _EXPORT_PAGE_SIZE)
        records.extend(batch)
        if len(batch) < _EXPORT_PAGE_SIZE:
            return records
        offset += _EXPORT_PAGE_SIZE
    logger.warning(
        "Export pagination hit the %d-page cap (%d rows accumulated); export may be truncated.",
        _EXPORT_MAX_PAGES, len(records),
    )
    return records


# ── On-page pagination (visible results) ────────────────────────────────────

# Page-size choices offered in the UI. "all" shows every matching row on one page.
PAGE_SIZE_OPTIONS = ["10", "50", "100", "500", "1000", "all"]
DEFAULT_PAGE_SIZE = "50"


def _parse_page_size(raw):
    """'all' -> None (no per-page cap); otherwise a positive int (default 50)."""
    if raw == "all":
        return None
    try:
        n = int(raw)
        return n if n > 0 else 50
    except (TypeError, ValueError):
        return 50


def _fetch_window(fetch_page, offset, count):
    """Fetch up to `count` rows starting at `offset`, chunked into <=500 backend
    calls (the API caps limit at 500). `count=None` fetches everything from offset.

    Returns (records, has_next). has_next is True when more rows likely exist past
    the returned window (i.e. the window filled completely on a chunk boundary).
    """
    records = []
    cur = offset
    for _ in range(_EXPORT_MAX_PAGES):
        if count is None:
            lim = _EXPORT_PAGE_SIZE
        else:
            lim = min(_EXPORT_PAGE_SIZE, count - len(records))
            if lim <= 0:
                return records, True   # window filled on a chunk boundary; more may exist
        batch = fetch_page(cur, lim)
        records.extend(batch)
        cur += len(batch)
        if len(batch) < lim:
            return records, False      # backend exhausted — definitely no next page
    logger.warning("Result window hit the %d-page cap at offset %d.", _EXPORT_MAX_PAGES, offset)
    return records, True


def _get_pager(page, page_size_raw, count, offset, records, has_next):
    """Pager context for GET (keyword/advanced) results — navigation via hx-get
    links that carry the current search params (minus page)."""
    base = {k: v for k, v in request.args.items() if k != "page"}
    return {
        "mode": "get",
        "page": page,
        "page_size": page_size_raw,
        "base_qs": urlencode(base),
        "has_prev": count is not None and page > 0,
        "has_next": count is not None and has_next,
        "start": offset + 1 if records else 0,
        "end": offset + len(records),
    }


# ── Healthcheck ───────────────────────────────────────────────────────────────

@app.get("/healthcheck")
def healthcheck():
    return {"status": "ok", "service": "metaminer-frontend"}


# ── Dashboard ─────────────────────────────────────────────────────────────────

@app.get("/")
def dashboard():
    health = {}
    summary = {}
    recent_tasks = []
    try:
        h = api_client.get_health()
        health = {
            "database": h.get("db", "unknown"),
            "redis": h.get("redis", "unknown"),
            "exiftool": h.get("exiftool", "unknown"),
        }
    except Exception as e:
        flash(f"Could not reach API: {e}", "error")
    try:
        summary = api_client.get_task_summary()
    except Exception:
        pass
    try:
        recent_tasks = api_client.list_tasks()[:10]
    except Exception:
        pass
    return render_template("dashboard.html", health=health, summary=summary, recent_tasks=recent_tasks)


# ── Projects ──────────────────────────────────────────────────────────────────

@app.get("/projects")
def projects_list():
    projects = []
    try:
        projects = api_client.list_projects()
    except Exception as e:
        flash(_api_error(e, "load projects"), "error")
    return render_template("projects/list.html", projects=projects)


@app.get("/projects/<int:pid>")
def project_detail(pid):
    project = None
    records = []
    truncated = False
    try:
        project = api_client.get_project(pid)
        # Reuse the metadata search with the Interesting-only filter scoped to this project.
        records = api_client.search_metadata(project_id=pid, interesting="true", limit=500)
        truncated = len(records) >= 500  # backend caps at 500; flag rather than silently drop
    except Exception as e:
        flash(_api_error(e, "load project"), "error")
        if project is None:
            return redirect(url_for("projects_list"))
    members = []
    try:
        members = api_client.list_members(pid)
    except Exception as e:
        flash(_api_error(e, "load members"), "error")
    return render_template("projects/detail.html", project=project,
                           records=records, truncated=truncated, members=members)


@app.get("/projects/new")
def project_new():
    return render_template("projects/form.html", project=None,
                           action=url_for("project_create"))


@app.post("/projects/new")
def project_create():
    name = request.form.get("name", "").strip()
    description = request.form.get("description", "").strip() or None
    if not name:
        flash("Name is required.", "error")
        return redirect(url_for("project_new"))
    try:
        api_client.create_project(name=name, description=description)
        flash(f"Project '{name}' created.", "success")
    except Exception as e:
        flash(_api_error(e, "create project"), "error")
    return redirect(url_for("projects_list"))


@app.get("/projects/<int:pid>/edit")
def project_edit(pid):
    try:
        project = api_client.get_project(pid)
    except Exception as e:
        flash(_api_error(e, "load project"), "error")
        return redirect(url_for("projects_list"))
    return render_template("projects/form.html", project=project,
                           action=url_for("project_update", pid=pid))


@app.post("/projects/<int:pid>/edit")
def project_update(pid):
    name = request.form.get("name", "").strip()
    description = request.form.get("description", "").strip() or None
    if not name:
        flash("Name is required.", "error")
        return redirect(url_for("project_edit", pid=pid))
    try:
        api_client.update_project(pid, name=name, description=description)
        flash("Project updated.", "success")
    except Exception as e:
        flash(_api_error(e, "update project"), "error")
    return redirect(url_for("projects_list"))


@app.post("/projects/<int:pid>/delete")
def project_delete(pid):
    try:
        api_client.delete_project(pid)
        flash("Project deleted.", "success")
    except Exception as e:
        flash(_api_error(e, "delete project"), "error")
    return redirect(url_for("projects_list"))


@app.post("/projects/<int:pid>/members")
def project_member_add(pid):
    try:
        api_client.add_member(pid, request.form.get("email", "").strip(),
                              request.form.get("role", "viewer"))
        flash("Member added.", "success")
    except Exception as e:
        flash(_api_error(e, "add member"), "error")
    return redirect(url_for("project_detail", pid=pid))


@app.post("/projects/<int:pid>/members/<int:uid>")
def project_member_update(pid, uid):
    try:
        api_client.update_member(pid, uid, request.form.get("role", "viewer"))
        flash("Member updated.", "success")
    except Exception as e:
        flash(_api_error(e, "update member"), "error")
    return redirect(url_for("project_detail", pid=pid))


@app.post("/projects/<int:pid>/members/<int:uid>/remove")
def project_member_remove(pid, uid):
    try:
        api_client.remove_member(pid, uid)
        flash("Member removed.", "success")
    except Exception as e:
        flash(_api_error(e, "remove member"), "error")
    return redirect(url_for("project_detail", pid=pid))


@app.post("/projects/<int:pid>/transfer")
def project_transfer(pid):
    try:
        api_client.transfer_project(pid, request.form.get("user_id", type=int))
        flash("Ownership transferred.", "success")
    except Exception as e:
        flash(_api_error(e, "transfer ownership"), "error")
    return redirect(url_for("project_detail", pid=pid))


# ── Submit: Manual ────────────────────────────────────────────────────────────

@app.get("/submit/manual")
def submit_manual():
    default_project_id = request.args.get("project_id", type=int)
    return render_template("submit/manual.html", projects=_projects("editor"),
                           default_project_id=default_project_id)


_limits_cache = {"at": 0.0, "upload_max_mb": None}


def _upload_limit():
    """Uploads follow the admin panel's limit; MAX_CONTENT_LENGTH is the fallback.

    Runs first, before CSRFProtect reads the form (and so the whole upload).
    """
    if request.endpoint != "submit_manual_post" or not session.get(api_client.TOKEN_KEY):
        return None
    if time.monotonic() - _limits_cache["at"] > 30:
        try:
            _limits_cache["upload_max_mb"] = api_client.get_limits()["upload_max_mb"]
            _limits_cache["at"] = time.monotonic()
        except Exception:
            pass
    if _limits_cache["upload_max_mb"]:
        request.max_content_length = int(_limits_cache["upload_max_mb"]) * 1024 * 1024
    return None


app.before_request_funcs.setdefault(None, []).insert(0, _upload_limit)


@app.post("/submit/manual")
def submit_manual_post():
    project_id = request.form.get("project_id", type=int)
    retain_files = bool(request.form.get("retain_files"))
    pdf_mode = bool(request.form.get("pdf_mode"))
    # Accept individual files AND a selected folder (webkitdirectory posts under folder_files).
    uploads = request.files.getlist("files") + request.files.getlist("folder_files")
    all_uploads = [f for f in uploads if f and f.filename]
    if not project_id:
        flash("Project is required.", "error")
        return redirect(url_for("submit_manual"))
    if not all_uploads:
        flash("Please select at least one file or folder.", "error")
        return redirect(url_for("submit_manual"))
    try:
        task = api_client.upload_files(
            project_id,
            [(_safe_upload_name(f.filename), f.stream, f.mimetype or "application/octet-stream")
             for f in all_uploads],
            retain_files, pdf_mode)
        flash(f"Manual job queued with {len(all_uploads)} file(s). Task ID: {task.get('id')}", "success")
        return redirect(url_for("task_detail", tid=task.get("id")))
    except Exception as e:
        flash(_api_error(e, "submit files"), "error")
    return redirect(url_for("submit_manual"))


# ── Submit: Crawl ─────────────────────────────────────────────────────────────

@app.get("/submit/crawl")
def submit_crawl():
    project_id = request.args.get("project_id", "")
    return render_template("submit/crawl.html", projects=_projects("editor"),
                           form={"project_id": str(project_id)})


@app.post("/submit/crawl")
def submit_crawl_post():
    project_id = request.form.get("project_id", type=int)
    depth_limit = request.form.get("depth_limit", type=int)
    file_types = request.form.getlist("allowed_file_types")
    extra = [t.strip().upper() for t in request.form.get("extra_types", "").split(",") if t.strip()]
    all_types = list(set(file_types + extra))

    urls_raw = request.form.get("urls", "")
    urls = [u.strip() for u in urls_raw.splitlines() if u.strip()]

    # Capture all submitted values so we can re-populate the form on error
    form = {
        "project_id": str(project_id or ""),
        "urls": urls_raw,
        "depth_limit": str(depth_limit or ""),
        "allowed_file_types": file_types,
        "extra_types": request.form.get("extra_types", ""),
        "full_download": bool(request.form.get("full_download")),
        "retain_files": bool(request.form.get("retain_files")),
        "deduplicate": bool(request.form.get("deduplicate")),
        "robotstxt_obey": bool(request.form.get("robotstxt_obey")),
        "crawl_images": bool(request.form.get("crawl_images")),
        "allow_cross_domain": bool(request.form.get("allow_cross_domain")),
    }

    if not project_id or not urls:
        flash("Project and at least one URL are required.", "error")
        return render_template("submit/crawl.html", projects=_projects("editor"), form=form)
    try:
        task = api_client.submit_crawl(
            project_id=project_id,
            urls=urls,
            depth_limit=depth_limit,
            allowed_file_types=all_types or None,
            full_download=form["full_download"],
            retain_files=form["retain_files"],
            deduplicate=form["deduplicate"],
            robotstxt_obey=form["robotstxt_obey"],
            crawl_images=form["crawl_images"],
            allow_cross_domain=form["allow_cross_domain"],
        )
        flash(f"Crawl queued. Task ID: {task.get('id')}", "success")
        return redirect(url_for("task_detail", tid=task.get("id")))
    except Exception as e:
        flash(_api_error(e, "submit crawl"), "error")
    return render_template("submit/crawl.html", projects=_projects("editor"), form=form)


# ── Tasks ─────────────────────────────────────────────────────────────────────

@app.get("/tasks")
def tasks_list():
    project_id = request.args.get("project_id", type=int)
    status = request.args.get("status") or None
    task_type = request.args.get("task_type") or None
    offset = request.args.get("offset", 0, type=int)
    tasks = []
    try:
        tasks = api_client.list_tasks(project_id=project_id, status=status, task_type=task_type)
    except Exception as e:
        flash(_api_error(e, "load tasks"), "error")
    return render_template("tasks/list.html", tasks=tasks, projects=_projects())


@app.get("/tasks/<int:tid>")
def task_detail(tid):
    try:
        task = api_client.get_task(tid)
    except Exception as e:
        flash(_api_error(e, "load task"), "error")
        return redirect(url_for("tasks_list"))
    logs = []
    try:
        logs = api_client.get_logs(task_id=tid, limit=200)
    except Exception:
        pass
    return render_template("tasks/detail.html", task=task, logs=logs)


@app.post("/tasks/<int:tid>/cancel")
def task_cancel(tid):
    try:
        api_client.cancel_task(tid)
        flash("Task cancellation requested.", "success")
    except Exception as e:
        flash(_api_error(e, "cancel task"), "error")
    return redirect(url_for("task_detail", tid=tid))


@app.get("/tasks/<int:tid>/_progress")
def task_progress(tid):
    try:
        task = api_client.get_task(tid)
    except Exception:
        return "<div id='task-progress'>Error loading status.</div>"
    return render_template("tasks/_progress.html", task=task)


# ── Metadata ──────────────────────────────────────────────────────────────────

@app.get("/metadata")
def metadata_search():
    mode = request.args.get("mode", "keyword")
    projects = _projects()
    records = []
    searched = bool(request.args)
    page_size_raw = request.args.get("page_size", DEFAULT_PAGE_SIZE)
    page = request.args.get("page", 0, type=int)
    pager = None

    if searched and mode != "query":
        try:
            kwargs = {k: v for k, v in request.args.items()
                      if v and k not in ("mode", "page", "page_size", "limit", "offset")}
            count = _parse_page_size(page_size_raw)
            offset = page * count if count is not None else 0
            records, has_next = _fetch_window(
                lambda off, lim: api_client.search_metadata(**kwargs, offset=off, limit=lim),
                offset, count,
            )
            pager = _get_pager(page, page_size_raw, count, offset, records, has_next)
        except Exception as e:
            flash(_api_error(e, "search metadata"), "error")

    # Query builder default state
    qb_fields  = [request.args.get(f"qb_field_{i}", "")  for i in range(5)]
    qb_ops     = [request.args.get(f"qb_op_{i}", "contains") for i in range(5)]
    qb_values  = [request.args.get(f"qb_value_{i}", "") for i in range(5)]
    qb_operator = request.args.get("qb_operator", "AND")
    qb_page_size = request.args.get("qb_page_size", DEFAULT_PAGE_SIZE)

    export_href = url_for("metadata_export") + "?" + request.query_string.decode()

    return render_template(
        "metadata/search.html",
        mode=mode, projects=projects, records=records, filters=_filters(), groups=_filter_groups(),
        searched=searched, export_href=export_href, pager=pager,
        page_size=page_size_raw, page_size_options=PAGE_SIZE_OPTIONS,
        qb_fields=qb_fields, qb_ops=qb_ops, qb_values=qb_values,
        qb_operator=qb_operator, qb_page_size=qb_page_size,
    )


@app.get("/metadata/results")
def metadata_results():
    """HTMX partial — returns just the results table for one page of results."""
    records = []
    searched = bool(request.args)
    page_size_raw = request.args.get("page_size", DEFAULT_PAGE_SIZE)
    page = request.args.get("page", 0, type=int)
    pager = None
    if searched:
        try:
            kwargs = {k: v for k, v in request.args.items()
                      if v and k not in ("mode", "page", "page_size", "limit", "offset")}
            count = _parse_page_size(page_size_raw)
            offset = page * count if count is not None else 0
            records, has_next = _fetch_window(
                lambda off, lim: api_client.search_metadata(**kwargs, offset=off, limit=lim),
                offset, count,
            )
            pager = _get_pager(page, page_size_raw, count, offset, records, has_next)
        except Exception as e:
            return f'<div id="results-container"><p class="flash flash-error">{_api_error(e)}</p></div>'
    export_href = url_for("metadata_export") + "?" + request.query_string.decode()
    return render_template("metadata/_results.html", records=records,
                           searched=searched, export_href=export_href, pager=pager)


@app.post("/metadata/query-results")
def metadata_query_results():
    """HTMX partial — executes a query builder POST and returns one page of results."""
    operator = request.form.get("qb_operator", "AND")
    page_size_raw = request.form.get("qb_page_size", DEFAULT_PAGE_SIZE)
    page = request.form.get("qb_page", 0, type=int)
    conditions = []
    for i in range(5):
        field = request.form.get(f"qb_field_{i}", "")
        op    = request.form.get(f"qb_op_{i}", "contains")
        value = request.form.get(f"qb_value_{i}", "")
        if field and value:
            conditions.append({"field": field, "op": op, "value": value})

    if not conditions:
        return '<div id="results-container"><p>Add at least one condition.</p></div>'

    count = _parse_page_size(page_size_raw)
    offset = page * count if count is not None else 0

    def fetch_page(off, lim):
        body = {"operator": operator, "conditions": conditions, "limit": lim, "offset": off}
        return api_client.query_metadata_tree(body)

    records = []
    try:
        records, has_next = _fetch_window(fetch_page, offset, count)
    except Exception as e:
        return f'<div id="results-container"><p class="flash flash-error">{_api_error(e)}</p></div>'
    export_form = {"operator": operator, "conditions": conditions}
    pager = {
        "mode": "post",
        "page": page,
        "page_size": page_size_raw,
        "operator": operator,
        "conditions": conditions,
        "has_prev": count is not None and page > 0,
        "has_next": count is not None and has_next,
        "start": offset + 1 if records else 0,
        "end": offset + len(records),
    }
    return render_template("metadata/_results.html", records=records, pager=pager,
                           searched=True, export_form=export_form)


@app.get("/metadata/export")
def metadata_export():
    """Download ALL matching keyword/advanced search results as CSV (paginated)."""
    kwargs = {k: v for k, v in request.args.items()
              if v and k not in ("mode", "page", "page_size", "limit", "offset")}
    try:
        records = _paginate(
            lambda off, lim: api_client.search_metadata(**kwargs, offset=off, limit=lim)
        )
    except Exception as e:
        flash(_api_error(e, "export"), "error")
        return redirect(url_for("metadata_search"))

    return Response(
        _records_to_csv(records),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=metadata.csv"},
    )


@app.post("/metadata/export-query")
def metadata_export_query():
    """Download ALL matching query-builder results as CSV (paginated)."""
    operator = request.form.get("qb_operator", "AND")
    conditions = []
    for i in range(5):
        field = request.form.get(f"qb_field_{i}", "")
        op    = request.form.get(f"qb_op_{i}", "contains")
        value = request.form.get(f"qb_value_{i}", "")
        if field and value:
            conditions.append({"field": field, "op": op, "value": value})

    if not conditions:
        flash("Add at least one condition before exporting.", "error")
        return redirect(url_for("metadata_search", mode="query"))

    def fetch_page(off, lim):
        body = {"operator": operator, "conditions": conditions, "limit": lim, "offset": off}
        return api_client.query_metadata_tree(body)

    try:
        records = _paginate(fetch_page)
    except Exception as e:
        flash(_api_error(e, "export"), "error")
        return redirect(url_for("metadata_search", mode="query"))

    return Response(
        _records_to_csv(records),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=metadata.csv"},
    )


@app.get("/metadata/<int:rid>")
def metadata_detail(rid):
    try:
        record = api_client.get_metadata(rid)
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            flash(f"Record #{rid} not found.", "error")
        else:
            flash(_api_error(e, "load record"), "error")
        return redirect(url_for("metadata_search"))
    except Exception as e:
        flash(_api_error(e, "load record"), "error")
        return redirect(url_for("metadata_search"))
    return render_template("metadata/detail.html", record=record)


@app.post("/metadata/<int:rid>/interesting")
def metadata_interesting(rid):
    """HTMX endpoint: set the Interesting flag to the target carried in hx-vals and
    return the swapped-in toggle button. The target is absolute (not a server-side
    flip), so concurrent toggles can't lose an update."""
    target = request.form.get("interesting", "").lower() == "true"
    try:
        record = api_client.set_metadata_interesting(rid, target)
        return render_template("metadata/_interesting_toggle.html", record=record)
    except Exception as e:
        # Surface the failure on the button itself (no silent swallow): re-render in
        # the original state (the negation of the attempted target) with an error title.
        return render_template(
            "metadata/_interesting_toggle.html",
            record={"id": rid, "interesting": not target},
            toggle_error=_api_error(e, "update record"),
        )


@app.post("/metadata/bulk-delete")
def metadata_bulk_delete():
    """Delete multiple metadata records (JSON body {ids:[...]}). Returns {deleted, requested}."""
    payload = request.get_json(silent=True) or {}
    ids = [int(i) for i in payload.get("ids", [])]
    if not ids:
        return {"deleted": 0, "requested": 0}
    try:
        return api_client.bulk_delete_metadata(ids)
    except Exception as e:
        return {"error": _api_error(e, "delete records")}, 502


@app.post("/metadata/<int:rid>/delete")
def metadata_delete(rid):
    """Delete a metadata record. From the results table (HTMX) the row is removed in place;
    from the detail page it redirects back to search."""
    htmx = request.headers.get("HX-Request") == "true"
    try:
        api_client.delete_metadata(rid)
        if htmx:
            return ""  # empty response → hx-swap removes the row
        flash(f"Metadata record #{rid} deleted.", "success")
    except Exception as e:
        if htmx:
            # Return a well-formed replacement row that surfaces the error (outerHTML swap).
            return f'<tr><td colspan="99" class="flash flash-error">Delete failed: {_api_error(e)}</td></tr>', 200
        flash(_api_error(e, "delete record"), "error")
        return redirect(url_for("metadata_detail", rid=rid))
    return redirect(url_for("metadata_search"))


# ── Logs ──────────────────────────────────────────────────────────────────────

@app.get("/logs")
def logs_list():
    level = request.args.get("level") or None
    task_id = request.args.get("task_id", type=int)
    submission_id = request.args.get("submission_id", type=int)
    since = request.args.get("since") or None
    until = request.args.get("until") or None
    limit = request.args.get("limit", 100, type=int)
    offset = request.args.get("offset", 0, type=int)
    logs = []
    try:
        logs = api_client.get_logs(level=level, task_id=task_id,
                                   submission_id=submission_id, since=since,
                                   until=until, limit=limit, offset=offset)
    except Exception as e:
        flash(_api_error(e, "load logs"), "error")
    return render_template("logs/list.html", logs=logs)


# ── Scheduled Crawls ──────────────────────────────────────────────────────────

@app.get("/scheduled-crawls")
def scheduled_crawls_list():
    schedules = []
    try:
        schedules = api_client.list_scheduled_crawls()
    except Exception as e:
        flash(_api_error(e, "load schedules"), "error")
    return render_template("scheduled_crawls/list.html", schedules=schedules)


@app.get("/scheduled-crawls/new")
def scheduled_crawl_new():
    return render_template("scheduled_crawls/form.html", schedule=None,
                           projects=_projects("editor"), action=url_for("scheduled_crawl_create"))


@app.post("/scheduled-crawls/new")
def scheduled_crawl_create():
    try:
        types_raw = request.form.get("allowed_file_types", "")
        types = [t.strip().upper() for t in types_raw.split(",") if t.strip()]
        urls = [u.strip() for u in request.form.get("urls", "").splitlines() if u.strip()]
        if not urls:
            flash("At least one URL is required.", "error")
            return redirect(url_for("scheduled_crawl_new"))
        api_client.create_scheduled_crawl(
            urls=urls,
            project_id=int(request.form["project_id"]),
            frequency_seconds=int(request.form["frequency_seconds"]),
            depth_limit=request.form.get("depth_limit", type=int),
            allowed_file_types=types or None,
            full_download=bool(request.form.get("full_download")),
            retain_files=bool(request.form.get("retain_files")),
            crawl_images=bool(request.form.get("crawl_images")),
            robotstxt_obey=bool(request.form.get("robotstxt_obey")),
            allow_cross_domain=bool(request.form.get("allow_cross_domain")),
        )
        flash("Scheduled crawl created.", "success")
    except Exception as e:
        flash(_api_error(e, "create schedule"), "error")
    return redirect(url_for("scheduled_crawls_list"))


@app.get("/scheduled-crawls/<int:sid>/edit")
def scheduled_crawl_edit(sid):
    try:
        schedule = api_client.get_scheduled_crawl(sid)
    except Exception as e:
        flash(_api_error(e, "load schedule"), "error")
        return redirect(url_for("scheduled_crawls_list"))
    return render_template("scheduled_crawls/form.html", schedule=schedule,
                           projects=_projects("editor"), action=url_for("scheduled_crawl_update", sid=sid))


@app.post("/scheduled-crawls/<int:sid>/edit")
def scheduled_crawl_update(sid):
    try:
        types_raw = request.form.get("allowed_file_types", "")
        types = [t.strip().upper() for t in types_raw.split(",") if t.strip()]
        urls = [u.strip() for u in request.form.get("urls", "").splitlines() if u.strip()]
        if not urls:
            flash("At least one URL is required.", "error")
            return redirect(url_for("scheduled_crawl_edit", sid=sid))
        api_client.update_scheduled_crawl(
            sid,
            urls=urls,
            frequency_seconds=int(request.form["frequency_seconds"]),
            depth_limit=request.form.get("depth_limit", type=int),
            allowed_file_types=types or None,
            full_download=bool(request.form.get("full_download")),
            retain_files=bool(request.form.get("retain_files")),
            crawl_images=bool(request.form.get("crawl_images")),
            robotstxt_obey=bool(request.form.get("robotstxt_obey")),
            allow_cross_domain=bool(request.form.get("allow_cross_domain")),
            is_active=bool(request.form.get("is_active")),
        )
        flash("Schedule updated.", "success")
    except Exception as e:
        flash(_api_error(e, "update schedule"), "error")
    return redirect(url_for("scheduled_crawls_list"))


@app.post("/scheduled-crawls/<int:sid>/delete")
def scheduled_crawl_delete(sid):
    try:
        api_client.delete_scheduled_crawl(sid)
        flash("Schedule deleted.", "success")
    except Exception as e:
        flash(_api_error(e, "delete schedule"), "error")
    return redirect(url_for("scheduled_crawls_list"))


@app.post("/scheduled-crawls/<int:sid>/toggle")
def scheduled_crawl_toggle(sid):
    try:
        sc = api_client.get_scheduled_crawl(sid)
        api_client.update_scheduled_crawl(sid, is_active=not sc["is_active"])
    except Exception as e:
        flash(_api_error(e, "toggle schedule"), "error")
    return redirect(url_for("scheduled_crawls_list"))


# ── Filters (auto-tagging criteria) ──────────────────────────────────────────────

DEFAULT_EMAIL_REGEX = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"


def _form_project_id():
    """Parse the project_id form field: empty string means global (None)."""
    raw = (request.form.get("project_id") or "").strip()
    return int(raw) if raw else None


@app.get("/filters")
def filters_list():
    filters = []
    try:
        filters = api_client.list_filters()
    except Exception as e:
        flash(_api_error(e, "load filters"), "error")
    return render_template("filters/list.html", filters=filters, projects=_projects())


@app.get("/filters/new")
def filter_new():
    return render_template("filters/form.html", flt=None, projects=_projects("editor"),
                           default_email_regex=DEFAULT_EMAIL_REGEX,
                           action=url_for("filter_create"))


@app.post("/filters/new")
def filter_create():
    try:
        project_id = _form_project_id()
        created = api_client.create_filter(
            name=request.form.get("name", "").strip(),
            filter_type=request.form.get("filter_type", "keyword"),
            value=request.form.get("value", ""),
            project_id=project_id,
            is_active=bool(request.form.get("is_active", "on")),
        )
        flash("Filter created.", "success")
        # Optionally apply to existing data.
        check = request.form.get("check_existing", "none")
        if check in ("project", "all"):
            scope = project_id if check == "project" else None
            api_client.backfill_filter(created["id"], project_id=scope)
            flash(
                "Backfill started — check the Tasks page for progress "
                f"({'this project' if check == 'project' else 'whole database'}).",
                "info",
            )
    except Exception as e:
        flash(_api_error(e, "create filter"), "error")
        return redirect(url_for("filter_new"))
    return redirect(url_for("filters_list"))


@app.get("/filters/<int:fid>/edit")
def filter_edit(fid):
    try:
        flt = api_client.get_filter(fid)
    except Exception as e:
        flash(_api_error(e, "load filter"), "error")
        return redirect(url_for("filters_list"))
    return render_template("filters/form.html", flt=flt, projects=_projects("editor"),
                           default_email_regex=DEFAULT_EMAIL_REGEX,
                           action=url_for("filter_update", fid=fid))


@app.post("/filters/<int:fid>/edit")
def filter_update(fid):
    try:
        api_client.update_filter(
            fid,
            name=request.form.get("name", "").strip(),
            filter_type=request.form.get("filter_type"),
            value=request.form.get("value"),
            is_active=bool(request.form.get("is_active")),
        )
        flash("Filter updated.", "success")
    except Exception as e:
        flash(_api_error(e, "update filter"), "error")
        return redirect(url_for("filter_edit", fid=fid))
    return redirect(url_for("filters_list"))


@app.post("/filters/<int:fid>/delete")
def filter_delete(fid):
    try:
        api_client.delete_filter(fid)
        flash("Filter deleted.", "success")
    except Exception as e:
        flash(_api_error(e, "delete filter"), "error")
    return redirect(url_for("filters_list"))


@app.post("/filters/<int:fid>/toggle")
def filter_toggle(fid):
    try:
        f = api_client.get_filter(fid)
        api_client.update_filter(fid, is_active=not f["is_active"])
    except Exception as e:
        flash(_api_error(e, "toggle filter"), "error")
    return redirect(url_for("filters_list"))


@app.post("/filters/<int:fid>/backfill")
def filter_backfill(fid):
    try:
        raw = (request.form.get("project_id") or "").strip()
        scope = int(raw) if raw else None
        api_client.backfill_filter(fid, project_id=scope)
        flash("Backfill started — check the Tasks page for progress.", "info")
    except Exception as e:
        flash(_api_error(e, "backfill filter"), "error")
    return redirect(url_for("filters_list"))


# ── Filter groups (OR-bundles of single filters) ─────────────────────────────────

def _form_filter_ids():
    """Parse the multi-select 'filter_ids' field into a list of ints."""
    return [int(x) for x in request.form.getlist("filter_ids") if x.strip()]


@app.get("/filter-groups")
def filter_groups_list():
    groups = []
    try:
        groups = api_client.list_filter_groups()
    except Exception as e:
        flash(_api_error(e, "load filter groups"), "error")
    return render_template("filter_groups/list.html", groups=groups, projects=_projects())


@app.get("/filter-groups/new")
def filter_group_new():
    return render_template("filter_groups/form.html", group=None, projects=_projects("editor"),
                           filters=_filters(), action=url_for("filter_group_create"))


@app.post("/filter-groups/new")
def filter_group_create():
    try:
        project_id = _form_project_id()
        created = api_client.create_filter_group(
            name=request.form.get("name", "").strip(),
            project_id=project_id,
            is_active=True,
            filter_ids=_form_filter_ids(),
        )
        flash("Filter group created.", "success")
        check = request.form.get("check_existing", "none")
        if check in ("project", "all"):
            scope = project_id if check == "project" else None
            api_client.backfill_filter_group(created["id"], project_id=scope)
            flash(
                "Backfill started — check the Tasks page for progress "
                f"({'this project' if check == 'project' else 'whole database'}).",
                "info",
            )
    except Exception as e:
        flash(_api_error(e, "create filter group"), "error")
        return redirect(url_for("filter_group_new"))
    return redirect(url_for("filter_groups_list"))


@app.get("/filter-groups/<int:gid>/edit")
def filter_group_edit(gid):
    try:
        group = api_client.get_filter_group(gid)
    except Exception as e:
        flash(_api_error(e, "load filter group"), "error")
        return redirect(url_for("filter_groups_list"))
    return render_template("filter_groups/form.html", group=group, projects=_projects("editor"),
                           filters=_filters(), action=url_for("filter_group_update", gid=gid))


@app.post("/filter-groups/<int:gid>/edit")
def filter_group_update(gid):
    try:
        api_client.update_filter_group(
            gid,
            name=request.form.get("name", "").strip(),
            is_active=bool(request.form.get("is_active")),
            filter_ids=_form_filter_ids(),  # [] clears membership
        )
        flash("Filter group updated.", "success")
    except Exception as e:
        flash(_api_error(e, "update filter group"), "error")
        return redirect(url_for("filter_group_edit", gid=gid))
    return redirect(url_for("filter_groups_list"))


@app.post("/filter-groups/<int:gid>/delete")
def filter_group_delete(gid):
    try:
        api_client.delete_filter_group(gid)
        flash("Filter group deleted.", "success")
    except Exception as e:
        flash(_api_error(e, "delete filter group"), "error")
    return redirect(url_for("filter_groups_list"))


@app.post("/filter-groups/<int:gid>/toggle")
def filter_group_toggle(gid):
    try:
        g = api_client.get_filter_group(gid)
        api_client.update_filter_group(gid, is_active=not g["is_active"])
    except Exception as e:
        flash(_api_error(e, "toggle filter group"), "error")
    return redirect(url_for("filter_groups_list"))


@app.post("/filter-groups/<int:gid>/backfill")
def filter_group_backfill(gid):
    try:
        raw = (request.form.get("project_id") or "").strip()
        scope = int(raw) if raw else None
        api_client.backfill_filter_group(gid, project_id=scope)
        flash("Backfill started — check the Tasks page for progress.", "info")
    except Exception as e:
        flash(_api_error(e, "backfill filter group"), "error")
    return redirect(url_for("filter_groups_list"))


# ── Telegram ──────────────────────────────────────────────────────────────────

def _telegram_page(**kwargs):
    status = {"credentials_ok": False, "session_ok": False}
    scrapes = []
    scheduled_scrapes = []
    try:
        status = api_client.get_telegram_status()
    except Exception:
        pass
    try:
        scrapes = api_client.list_telegram_scrapes()
    except Exception:
        pass
    try:
        scheduled_scrapes = api_client.list_scheduled_telegram_scrapes()
    except Exception:
        pass
    return render_template(
        "telegram/index.html",
        status=status,
        scrapes=scrapes,
        scheduled_scrapes=scheduled_scrapes,
        projects=_projects("editor"),
        **kwargs,
    )


@app.get("/telegram")
def telegram_index():
    auth_step = session.get("tg_auth_step")
    auth_phone = session.get("tg_auth_phone")
    return _telegram_page(auth_step=auth_step, auth_phone=auth_phone)


@app.post("/telegram/credentials")
def telegram_save_credentials():
    api_id = request.form.get("api_id", "").strip()
    api_hash = request.form.get("api_hash", "").strip()
    if not api_id or not api_hash:
        flash("API ID and API Hash are required.", "error")
    else:
        try:
            api_client.upsert_telegram_credentials(api_id, api_hash)
            flash("Credentials saved.", "success")
        except Exception as e:
            flash(_api_error(e, "save credentials"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/credentials/delete")
def telegram_remove_credentials():
    try:
        api_client.delete_telegram_credentials()
        flash("Credentials removed.", "success")
    except Exception as e:
        flash(_api_error(e, "remove credentials"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/auth/start")
def telegram_auth_start_post():
    phone = request.form.get("phone", "").strip()
    if not phone:
        flash("Phone number is required.", "error")
        return redirect(url_for("telegram_index"))
    try:
        api_client.telegram_auth_start(phone)
        session["tg_auth_step"] = "verify"
        session["tg_auth_phone"] = phone
        flash(f"Code sent to {phone}.", "success")
    except Exception as e:
        flash(_api_error(e, "start auth"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/auth/verify")
def telegram_auth_verify_post():
    phone = request.form.get("phone", "").strip()
    code = request.form.get("code", "").strip()
    password = request.form.get("password", "").strip() or None
    try:
        api_client.telegram_auth_verify(phone, code, password)
        session.pop("tg_auth_step", None)
        session.pop("tg_auth_phone", None)
        flash("Authenticated successfully.", "success")
    except Exception as e:
        flash(_api_error(e, "verify code"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/scrape")
def telegram_submit_scrape_post():
    try:
        task = api_client.submit_telegram_scrape(
            project_id=int(request.form["project_id"]),
            channel=request.form["channel"],
            max_files=request.form.get("max_files", type=int),
            max_file_size_mb=request.form.get("max_file_size_mb", type=int),
            date_from=request.form.get("date_from") or None,
            date_to=request.form.get("date_to") or None,
            retain_files=bool(request.form.get("retain_files")),
            deduplicate=bool(request.form.get("deduplicate")),
            pdf_mode=bool(request.form.get("pdf_mode")),
        )
        flash(f"Scrape queued. Task ID: {task.get('id')}", "success")
        return redirect(url_for("task_detail", tid=task.get("id")))
    except Exception as e:
        flash(_api_error(e, "submit scrape"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/scrape/<int:tid>/cancel")
def telegram_cancel_scrape(tid):
    try:
        api_client.cancel_telegram_scrape(tid)
        flash("Scrape cancellation requested.", "success")
    except Exception as e:
        flash(_api_error(e, "cancel scrape"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/scheduled")
def telegram_create_scheduled():
    try:
        api_client.create_scheduled_telegram_scrape(
            project_id=int(request.form["project_id"]),
            channel=request.form["channel"],
            frequency_seconds=int(request.form["frequency_seconds"]),
            max_files=request.form.get("max_files", type=int),
            date_range_days=request.form.get("date_range_days", type=int),
            retain_files=bool(request.form.get("retain_files")),
            deduplicate=bool(request.form.get("deduplicate")),
            pdf_mode=bool(request.form.get("pdf_mode")),
        )
        flash("Scheduled scrape created.", "success")
    except Exception as e:
        flash(_api_error(e, "create schedule"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/scheduled/<int:sid>/toggle")
def telegram_toggle_scheduled(sid):
    try:
        ss = api_client.list_scheduled_telegram_scrapes()
        rec = next((s for s in ss if s["id"] == sid), None)
        if rec:
            api_client.update_scheduled_telegram_scrape(sid, is_active=not rec["is_active"])
    except Exception as e:
        flash(_api_error(e, "toggle schedule"), "error")
    return redirect(url_for("telegram_index"))


@app.post("/telegram/scheduled/<int:sid>/delete")
def telegram_delete_scheduled(sid):
    try:
        api_client.delete_scheduled_telegram_scrape(sid)
        flash("Schedule deleted.", "success")
    except Exception as e:
        flash(_api_error(e, "delete schedule"), "error")
    return redirect(url_for("telegram_index"))
