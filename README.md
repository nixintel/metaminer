# Metaminer

Metaminer is a metadata extraction service that processes file uploads and web crawls. Users can submit files to extract metadata and save it to a database. The crawl mode uses Scrapy to crawl a target website and discover files likely to contain metadata. All extracted metadata is saved to a database. Crawling tasks can be on-demand or scheduled. Scheduled tasks revisit a website periodically but will only add new metadata not previously collected.

Crawl options are highly configurable and can be tweaked to optimise collection. See API docs for more info.

Metaminer also builds in a PDF rollback mode. For some PDF documents Exiftool can rollback changes and recover previously hidden metadata. Metaminer will always attempt to do this by default but it can be disabled.

It uses FastAPI for the REST interface, SQLAlchemy for database access, Celery + Redis for async task processing, and Scrapy for web crawl file discovery and download. A Flask web GUI is available for all core functionality.

> **Note:** The Telegram scraping feature is not yet functional. The API endpoints and UI are present but the integration is incomplete.

---

## Deploying with Docker Compose

### Prerequisites

- Docker and Docker Compose installed
- Git

### Steps

```bash
# 1. Clone the repository
git clone https://github.com/nixintel/metaminer
cd metaminer

# 2. Create your environment file
cp .env.example .env
# Set SECRET_KEY (the GUI refuses to start without it):
python -c "import secrets; print('SECRET_KEY=' + secrets.token_urlsafe(32))" >> .env
# .env holds only connections, secrets, paths and process counts. Everything else
# is set in the GUI under Settings once you're logged in (see "Settings" below).

# 3. Build and start all services
# The one-off `migrate` service applies database migrations first; the other services wait for it.
docker compose up --build -d

# 4. Create the first admin account (prompts for a password, at least 12 characters)
docker compose run --rm api python -m app.cli create-admin --email you@example.com

# 5. Verify everything is running
docker compose ps
curl http://localhost:8000/healthcheck
```

The web GUI is available at `http://localhost:5000`. Log in with the admin account; admins create the other accounts on the **Users** page.

The API is available at `http://localhost:8000`. Swagger UI (`/docs`), ReDoc (`/redoc`) and `/openapi.json` are served only when `DEBUG=true`.

Upgrading an existing install: `docker compose up --build -d` runs the migrations. The first `create-admin` takes ownership of any projects created before accounts existed.

To apply migrations by hand: `docker compose run --rm migrate` (or `python -m app.cli db upgrade`).

To stop the stack:
```bash
docker compose down
```
---

## Accounts and access

Everyone logs in. Accounts are created by admins (there is no sign-up), and passwords must be at least `PASSWORD_MIN_LENGTH` (12) characters. After `LOGIN_MAX_FAILURES` failed logins an account is locked for `LOGIN_LOCKOUT_MINUTES`. The GUI also limits failed logins per client IP (`GUI_LOGIN_MAX_FAILURES`).

Each project has one owner and any number of members:

| | Viewer | Editor | Owner | Admin |
| --- | --- | --- | --- | --- |
| See the project, its tasks, metadata and logs | ✓ | ✓ | ✓ | all projects |
| Start crawls, uploads and schedules; edit filters; mark metadata | | ✓ | ✓ | ✓ |
| Delete metadata | | only from their own tasks | ✓ | ✓ |
| Rename or delete the project, manage members, transfer ownership | | | ✓ | ✓ |
| Manage users, Telegram credentials, global filters, path submissions | | | | ✓ |

Any user can create projects; project names are unique per owner. Records in a project you can't see return `404`; actions your role doesn't allow return `403`.

## Settings

Admins change most settings in the GUI under **Settings**: crawler, proxy, extraction, retention, agents, Telegram limits, accounts and logs. A saved value reaches the API and workers within a few seconds, with no restart. Crawls already running keep the values they started with, and the log settings marked "takes effect after a restart" need one.

Each setting comes from, in order: the panel, then `.env` or the environment, then the default in `config.py`. The panel shows which, and **Reset** drops the panel value. The proxy URL and login can only be set in the panel, so they never sit in a file or a container's environment. Values are checked before they're saved; a bad one is refused with a message.

`.env` keeps what a process needs before it can reach the database: connection URLs, `SECRET_KEY`, the S3 key pair, Telegram API credentials, server paths (`MANUAL_SUBMIT_ROOTS`, `EXIFTOOL_PATH`), process counts and the GUI's own options. See `.env.example`. Compose passes `.env` to the containers at runtime; `.dockerignore` keeps it out of the images.

The API has the same settings at `GET/PATCH /api/v1/admin/settings` and `DELETE /api/v1/admin/settings/{key}` (admins only).

## Retained files

Files submitted or crawled with `retain_files` are kept after extraction. **Settings → Retention → Where retained files go** chooses:

- `local` (default, for development): under `RETAINED_FILES_DIR/<project_id>/`.
- `s3` (for production): in the panel's bucket, under its key prefix, on AWS or any S3-compatible store (set the endpoint URL for MinIO, R2 and similar). Credentials come from `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` in `.env` if set, otherwise from boto3's usual chain (environment, profile, IAM role).

Switching storage doesn't move files kept before the switch.

## Internal addresses

Crawls never reach private, loopback, link-local, shared (100.64/10, used by Tailscale), multicast or cloud metadata addresses, for IPv4 and IPv6, and only `http` and `https` URLs are crawled. To crawl an internal site on purpose, add it under **Settings → Crawler → Internal targets allowed**: a network (`10.1.0.0/16`), an address, or a hostname (`*.corp.example` for a domain and every name under it).

There are two checks:

- When a crawl or schedule is saved, URLs whose host is an internal address written out, or a name like `localhost`, are refused with a 422. The API doesn't look names up, so the central server never queries DNS for the sites users ask about.
- While crawling, every request is checked again, redirects included, and so is the address each hostname resolves to, at the moment of connecting. A name that points inside, or whose DNS answer changes, is refused. The crawl reports a refused name as a failed DNS lookup, and the task log says it was blocked.

With a proxy set, the proxy resolves hostnames, so only addresses written in URLs can be checked. Configure the proxy itself not to reach internal networks.

## Crawl agents

Crawls can run on remote crawl agents instead of the `worker-crawl` service. **Settings → Agents → Run crawls on** switches manual and scheduled crawls together. It applies to crawls started after the change and defaults to `celery`.

```bash
docker compose exec api python -m app.cli agent enrol --name agent-1   # prints a single-use token, once
docker compose exec api python -m app.cli agent list
docker compose exec api python -m app.cli agent drain agent-1          # finish the current job, take no more
docker compose exec api python -m app.cli agent revoke agent-1         # token stops working; its jobs are requeued
```

An agent swaps the enrolment token for its own token at `POST /agent/v1/register`. Agent tokens work only under `/agent/v1`, and user logins only under `/api/v1`. Each start URL becomes a job. An agent claims a job, renews its lease with heartbeats, and sends results in batches. A job whose agent stops responding goes back to the queue after 90 seconds, up to **Attempts per start URL** times. Only one job per site runs at a time. Results carry receipts, so a batch sent twice, or sent again after a job moves to another agent, is saved once. Cancelling a crawl stops queued jobs at once and running ones at their next heartbeat (every 20 seconds); results already received are kept.

### Running an agent

The agent is its own small image (`Dockerfile.agent`). It holds only the crawl and extraction code, has no database or server code, and runs as a non-root user. On the agent's server:

```bash
# .env.agent (git-ignored)
METAMINER_API_URL=https://central.example        # the central API
METAMINER_ENROLMENT_TOKEN=mme_...                # from `agent enrol`; first start only

docker compose -f docker-compose.agent.yml up -d --build
docker compose -f docker-compose.agent.yml run --rm agent python -m app.agent --check
```

On first start the agent registers and keeps its own token in the `agent-data` volume, so the enrolment token can then be removed from `.env.agent`. Crawl settings (delays, proxy, file types, internal targets) come from the central panel with each job. Only the agent's own settings are set here:

| Variable | Default | |
|---|---|---|
| `METAMINER_CAPACITY` | 1 | Crawls at once (1-10). Each is a Scrapy process of 30-150 MB |
| `METAMINER_SPOOL_MAX_MB` | 500 | Disk for results not yet sent. When full, the crawl pauses until they're sent |
| `METAMINER_SHUTDOWN_GRACE_SECONDS` | 120 | On stop, how long running crawls get to finish before they're handed back |
| `METAMINER_POLL_SECONDS` | 10 | How often an idle agent asks for work |

The agent extracts metadata itself and sends only results, and retained files if a crawl keeps them. If the API can't be reached, results wait on disk and are sent once it's back; a crawl isn't reported finished until everything has arrived. On `docker compose down` the agent stops taking work, lets running crawls finish within the grace period, then hands the rest back (this doesn't use up an attempt). A job that moves to another agent starts again from the top; receipts stop repeats being saved twice.

## Extraction on its own

`app/extraction` reads metadata from local files with exiftool and needs no database, Redis or network. It's what remote crawl agents will run:

```bash
python -m app.extraction --pdf-mode on report.pdf photo.jpg   # one JSON result per line
```

---

## API Overview

Base API prefix: `/api/v1`
Interactive docs: `/docs` (Swagger UI) and `/redoc`, when `DEBUG=true`

Every endpoint except `/healthcheck` and `/auth/login` needs a session token. Log in, then send the token as a bearer header:

```bash
TOKEN=$(curl -s -X POST http://localhost:8000/api/v1/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email": "you@example.com", "password": "..."}' | python -c "import json,sys; print(json.load(sys.stdin)['token'])")

curl -H "Authorization: Bearer $TOKEN" http://localhost:8000/api/v1/projects
```

Tokens last `SESSION_TTL_HOURS` (12). The examples below leave the header out for brevity.

| Method | Path | Description |
| ------ | ---- | ----------- |
| `POST` | `/api/v1/auth/login` | Email and password in, `{token, expires_at, user}` out |
| `POST` | `/api/v1/auth/logout` | End this session |
| `GET` | `/api/v1/auth/me` | The logged-in user |
| `POST` | `/api/v1/auth/password` | Change password (`current_password`, `new_password`); ends your other sessions |
| `GET`, `POST` | `/api/v1/users` | Admin: list or create users |
| `GET`, `PATCH` | `/api/v1/users/{user_id}` | Admin: view, change role, deactivate or reset password |

---

### Health

**`GET /healthcheck`**

Checks database, Redis, and exiftool availability. Returns `503` if any service is unavailable.

```bash
curl http://localhost:8000/healthcheck
```

Response:
```json
{"db": "ok", "redis": "ok", "exiftool": "ok", "status": "ok"}
```

---

### Projects

| Method | Path | Description |
| ------ | ---- | ----------- |
| `POST` | `/api/v1/projects` | Create a project — returns `201` |
| `GET` | `/api/v1/projects` | List all projects |
| `GET` | `/api/v1/projects/{project_id}` | Get a project by ID |
| `PATCH` | `/api/v1/projects/{project_id}` | Update name or description |
| `DELETE` | `/api/v1/projects/{project_id}` | Delete a project — returns `204` |
| `GET` | `/api/v1/projects/{project_id}/members` | List members and roles |
| `POST` | `/api/v1/projects/{project_id}/members` | Owner: add a user by email as `viewer` or `editor` |
| `PATCH`, `DELETE` | `/api/v1/projects/{project_id}/members/{user_id}` | Owner: change a member's role or remove them |
| `POST` | `/api/v1/projects/{project_id}/transfer` | Owner: make another member the owner (`{"user_id": ...}`) |

**Create a project:**
```bash
curl -X POST http://localhost:8000/api/v1/projects \
  -H 'Content-Type: application/json' \
  -d '{"name": "My Project", "description": "optional"}'
```

---

### Submissions

Submit files for metadata extraction. Files and directories are processed as a background task.

| Method | Path | Description |
| ------ | ---- | ----------- |
| `POST` | `/api/v1/submissions/upload` | Upload files (multipart, field `files`, repeatable) — async, returns `202` |
| `POST` | `/api/v1/submissions/manual` | Admin: extract files already on the server, under `MANUAL_SUBMIT_ROOTS` — async, returns `202` |

**Upload files:**
```bash
curl -X POST http://localhost:8000/api/v1/submissions/upload \
  -H "Authorization: Bearer $TOKEN" \
  -F project_id=1 -F files=@report.pdf -F files=@slides.pptx
```

The whole upload is limited to `UPLOAD_MAX_MB` (500).

**Path submissions** (`/submissions/manual`) read files from the server's own disk, so they are admin-only and limited to the folders listed in `MANUAL_SUBMIT_ROOTS` (empty by default, which disables them). Paths are resolved, symlinks included, before the check.

**Request body:**
```json
{
  "project_id": 1,
  "paths": ["/app/data/folder", "/app/data/extra.xlsx"],
  "retain_files": false,
  "pdf_mode": true
}
```

- `paths`: list of file or directory paths; directories are walked recursively
- `retain_files`: copy files into the project's retained storage after extraction
- `pdf_mode`: run exiftool rollback extraction on PDFs in addition to standard extraction

Returns a task ID to poll for progress.

```bash
curl -X POST http://localhost:8000/api/v1/submissions/manual \
  -H 'Content-Type: application/json' \
  -d '{"project_id": 1, "paths": ["/app/data/report.pdf"], "retain_files": false, "pdf_mode": true}'
```

---

### Crawl

Crawl a website and extract metadata from all discovered files.

**`POST /api/v1/crawl`** — enqueues an async task, returns `202`

Request body:
```json
{
  "project_id": 1,
  "url": "https://example.com",
  "depth_limit": 3,
  "allowed_file_types": ["pdf", "docx", "xlsx"],
  "full_download": false,
  "retain_files": false,
  "deduplicate": true,
  "robotstxt_obey": true,
  "crawl_images": false,
  "allow_cross_domain": false
}
```

| Field | Default | Description |
| ----- | ------- | ----------- |
| `depth_limit` | 3 | How many link-hops from the start URL to follow |
| `allowed_file_types` | all | File extensions to download (e.g. `["pdf", "docx"]`) |
| `full_download` | `false` | Download complete files; `false` uses partial download for metadata only |
| `retain_files` | `false` | Keep downloaded files in project storage |
| `deduplicate` | `true` | Skip files already processed in this project (matched by URL + ETag/hash) |
| `robotstxt_obey` | `true` | Respect `robots.txt` |
| `crawl_images` | `false` | Include image files in crawl |
| `allow_cross_domain` | `false` | Follow links to external domains |

```bash
curl -X POST http://localhost:8000/api/v1/crawl \
  -H 'Content-Type: application/json' \
  -d '{"project_id": 1, "url": "https://example.com", "depth_limit": 2, "allowed_file_types": ["pdf"], "deduplicate": true}'
```

---

### Scheduled Crawls

Run a crawl automatically on a recurring interval.

| Method | Path | Description |
| ------ | ---- | ----------- |
| `POST` | `/api/v1/scheduled-crawls` | Create a scheduled crawl — returns `201` |
| `GET` | `/api/v1/scheduled-crawls` | List all scheduled crawls (filter: `?project_id=`) |
| `GET` | `/api/v1/scheduled-crawls/{schedule_id}` | Get a scheduled crawl by ID |
| `PATCH` | `/api/v1/scheduled-crawls/{schedule_id}` | Update settings or toggle `is_active` |
| `DELETE` | `/api/v1/scheduled-crawls/{schedule_id}` | Delete a scheduled crawl — returns `204` |

**Create body:**
```json
{
  "project_id": 1,
  "url": "https://example.com",
  "frequency_seconds": 86400,
  "depth_limit": 3,
  "allowed_file_types": ["pdf"],
  "full_download": false,
  "retain_files": false,
  "crawl_images": false,
  "robotstxt_obey": true
}
```

`frequency_seconds` minimum is `60`. The response includes `last_run_at` and `next_run_at`.

**Pause a schedule:**
```bash
curl -X PATCH http://localhost:8000/api/v1/scheduled-crawls/1 \
  -H 'Content-Type: application/json' \
  -d '{"is_active": false}'
```

---

### Tasks

Monitor and cancel async tasks (manual submissions and crawls).

| Method | Path | Description |
| ------ | ---- | ----------- |
| `GET` | `/api/v1/tasks` | List tasks (filter: `?project_id=`, `?status=`, `?task_type=`) |
| `GET` | `/api/v1/tasks/summary` | Aggregated counts by status (filter: `?project_id=`) |
| `GET` | `/api/v1/tasks/{task_id}` | Get a task by ID |
| `DELETE` | `/api/v1/tasks/{task_id}` | Cancel a pending or running task — returns `409` if already terminal |

Task status values: `pending`, `running`, `completed`, `failed`, `cancelled`

Task type values: `manual`, `crawl`, `telegram`

Task response includes: `files_found`, `files_processed`, `crawl_failures`, `crawl_errors`, `skipped_duplicates`, `error_message`, `created_at`, `started_at`, `completed_at`

```bash
# List running tasks for a project
curl "http://localhost:8000/api/v1/tasks?project_id=1&status=running"

# Get task counts for a dashboard
curl "http://localhost:8000/api/v1/tasks/summary?project_id=1"

# Cancel a task
curl -X DELETE http://localhost:8000/api/v1/tasks/42
```

---

### Metadata

Search and filter extracted metadata records.

**`GET /api/v1/metadata`**

All parameters are optional.

| Parameter | Description |
| --------- | ----------- |
| `project_id` | Filter by project |
| `task_id` | Filter by task — returns only records from files submitted by that task |
| `file_type` | Exact match (case-insensitive), e.g. `PDF` |
| `file_type__in` | Comma-separated list, e.g. `PDF,DOCX,XLSX` |
| `author` | Partial match (case-insensitive) |
| `title` | Partial match (case-insensitive) |
| `creator_tool` | Partial match (case-insensitive) |
| `producer` | Partial match (case-insensitive) |
| `mime_type` | Exact match |
| `pdf_variant` | `original` or `rollback` |
| `submission_mode` | `manual` or `crawl` |
| `source_url__contains` | Substring match on the source URL |
| `extracted_after` | ISO 8601 datetime — records extracted after this time |
| `extracted_before` | ISO 8601 datetime — records extracted before this time |
| `q` | Full-text search across author, title, creator_tool, producer, file name, and raw exiftool JSON |
| `raw_contains` | Substring search inside the raw exiftool JSON |
| `sort_by` | Field to sort by (default: `extracted_at`) |
| `order` | `asc` or `desc` (default: `desc`) |
| `limit` | Results per page, 1–500 (default: `50`) |
| `offset` | Pagination offset (default: `0`) |

```bash
# PDFs authored by Alice in project 1
curl "http://localhost:8000/api/v1/metadata?project_id=1&file_type=PDF&author=alice"

# Files from a crawl, paginated
curl "http://localhost:8000/api/v1/metadata?project_id=1&submission_mode=crawl&limit=20&offset=40"

# Full-text search
curl "http://localhost:8000/api/v1/metadata?project_id=1&q=annual+report"

# All metadata from a specific task
curl "http://localhost:8000/api/v1/metadata?task_id=42"
```

**`POST /api/v1/metadata/query`**

Accepts a nested JSON filter tree supporting `AND`/`OR` logic across multiple fields.

```json
{
  "operator": "AND",
  "conditions": [
    {"field": "author", "op": "contains", "value": "Smith"},
    {
      "operator": "OR",
      "conditions": [
        {"field": "title", "op": "contains", "value": "report"},
        {"field": "file_type", "op": "equals", "value": "PDF"}
      ]
    }
  ],
  "sort_by": "extracted_at",
  "order": "desc",
  "limit": 50,
  "offset": 0
}
```

Supported operators: `contains`, `equals`, `starts_with`, `before`, `after`, `in`

---

### Logs

**`GET /api/v1/logs`**

| Parameter | Description |
| --------- | ----------- |
| `level` | `DEBUG`, `INFO`, `WARNING`, or `ERROR` |
| `task_id` | Filter by task |
| `submission_id` | Filter by submission |
| `since` | ISO 8601 datetime |
| `until` | ISO 8601 datetime |
| `limit` | 1–1000 (default: `100`) |
| `offset` | Pagination offset (default: `0`) |

```bash
curl "http://localhost:8000/api/v1/logs?level=ERROR&limit=50"
```

---

## Running Tests

The production image doesn't include the test tools. Rebuild the `api` image with them first:

```bash
docker compose build --build-arg INSTALL_DEV=true api
docker compose up -d api
```

**Unit tests** (no infrastructure required):

```bash
docker compose exec api pytest -m unit -v
```

**Local tests** (start local HTTP servers and a proxy, and run exiftool; no database or internet needed):

```bash
docker compose exec api pytest -m local -v
```

**Integration tests** (requires the postgres service to be running):

```bash
# Create the test database once
docker compose exec postgres psql -U metaminer -c "CREATE DATABASE metaminer_test;"

# Run integration tests
docker compose exec -e TEST_DATABASE_URL=postgresql+asyncpg://metaminer:metaminer@postgres:5432/metaminer_test api pytest -m integration -v
```

**All tests:**

```bash
docker compose exec -e TEST_DATABASE_URL=postgresql+asyncpg://metaminer:metaminer@postgres:5432/metaminer_test api pytest -v
```

CI runs the same unit and integration tests on every push (`.github/workflows/tests.yml`).

---

## Updating dependencies

Dependencies are pinned with hashes. Edit the top-level files, then regenerate the lock files with [uv](https://docs.astral.sh/uv/):

| Edit | Generated lock | Used by |
|---|---|---|
| `requirements.in` | `requirements.txt` | Docker image |
| `requirements-dev.in` | `requirements-dev.txt` | Tests and CI |
| `requirements-agent.in` | `requirements-agent.txt` | Crawl agent image (`Dockerfile.agent`) |

```bash
uv pip compile requirements.in -o requirements.txt --universal --python-version 3.12 --generate-hashes
uv pip compile requirements-dev.in -o requirements-dev.txt --universal --python-version 3.12 --generate-hashes
uv pip compile requirements-agent.in -c requirements.txt -o requirements-agent.txt --universal --python-version 3.12 --generate-hashes
```

Always regenerate all three, in that order: the dev and agent locks are constrained to the versions in `requirements.txt`, so the agent runs exactly the Scrapy the tests use (a unit test checks this). Add `--upgrade` to move everything to the latest allowed versions. CI fails if the lock files are out of date with the `.in` files.
