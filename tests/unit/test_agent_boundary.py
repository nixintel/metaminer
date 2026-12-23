"""
The crawl agent ships app/agent, app/crawler and app/extraction only, with its own
small set of packages (requirements-agent.txt). Checked two ways:

  - at runtime: importing the agent and the crawl code it runs loads no server
    package and no other app module;
  - statically: every import in those packages, including inside functions, is the
    standard library, an allowed package, or one of the three packages.

app/crawler/download_manager.py is server-side (it saves crawl results to the
database) and isn't shipped.
"""
import ast
import json
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
SHIPPED = ("agent", "crawler", "extraction")
SERVER_ONLY = {ROOT / "app" / "crawler" / "download_manager.py"}

# Third-party packages the agent may use. Keep in step with requirements-agent.in.
ALLOWED_THIRD_PARTY = {"pydantic", "pydantic_settings", "tenacity", "httpx", "scrapy",
                       "twisted", "zope"}

FORBIDDEN = {"sqlalchemy", "asyncpg", "alembic", "celery", "kombu", "redis", "fastapi",
             "starlette", "flask", "telethon", "boto3", "config"}


def _shipped(module: str) -> bool:
    parts = module.split(".")
    return parts[0] == "app" and (len(parts) == 1 or parts[1] in SHIPPED)


def test_agent_loads_nothing_from_the_server():
    code = (
        "import json, sys\n"
        "import app.agent.__main__, app.agent.worker, app.crawler.runner\n"
        "import app.crawler.scrapy_crawler, app.crawler.guard_resolver, app.crawler.middlewares\n"
        "print(json.dumps(sorted(sys.modules)))\n"
    )
    loaded = json.loads(subprocess.run([sys.executable, "-c", code], cwd=ROOT,
                                       capture_output=True, text=True, check=True).stdout)
    forbidden = sorted(m for m in loaded if m.split(".")[0] in FORBIDDEN)
    other_app = sorted(m for m in loaded if m.startswith("app.") and not _shipped(m))
    assert forbidden == [], f"the agent loads {forbidden}"
    assert other_app == [], f"the agent loads server modules: {other_app}"


def _imports(tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield node.lineno, alias.name
        elif isinstance(node, ast.ImportFrom) and not node.level:
            yield node.lineno, node.module


def test_shipped_packages_import_only_what_the_agent_image_has():
    bad = []
    for package in SHIPPED:
        for path in sorted((ROOT / "app" / package).rglob("*.py")):
            if path in SERVER_ONLY:
                continue
            for lineno, name in _imports(ast.parse(path.read_text(encoding="utf-8"))):
                top = name.split(".")[0]
                if top in sys.stdlib_module_names or top in ALLOWED_THIRD_PARTY or top == "__future__":
                    continue
                if _shipped(name):
                    continue
                bad.append(f"{path.relative_to(ROOT)}:{lineno} imports {name}")
    assert bad == []


def test_agent_requirements_name_the_allowed_packages():
    names = set()
    for line in (ROOT / "requirements-agent.in").read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line and not line.startswith("-"):
            names.add(line.split(">")[0].split("=")[0].split("[")[0].strip().replace("-", "_"))
    # scrapy brings twisted and zope; the rest are named directly.
    assert names == ALLOWED_THIRD_PARTY - {"twisted", "zope"}


def _pins(path: Path) -> dict[str, str]:
    pins = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "==" in line and not line.startswith((" ", "#")):
            name, version = line.split(" ", 1)[0].split("==")
            pins[name.lower().split("[")[0]] = version
    return pins


def test_agent_lock_matches_the_server_lock():
    """The spider is tested with the server's packages, so the agent must run the same ones."""
    agent, server = _pins(ROOT / "requirements-agent.txt"), _pins(ROOT / "requirements.txt")
    assert "scrapy" in agent and "sqlalchemy" not in agent
    differ = {k: (v, server.get(k)) for k, v in agent.items() if server.get(k) != v}
    assert differ == {}, f"agent lock differs from requirements.txt: {differ}"
