"""
app/extraction is what agents will run, so it must not reach the database, Redis,
Celery or the rest of the app. Checked two ways:

  - at runtime: importing it in a fresh interpreter loads none of them;
  - statically: no import anywhere in the package, including inside functions,
    names anything outside the standard library and a short allowlist.
"""
import ast
import json
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "app" / "extraction"

# Third-party packages extraction may use. Add to this list deliberately.
ALLOWED_THIRD_PARTY = {"pydantic", "pydantic_settings", "tenacity"}

FORBIDDEN = {
    "sqlalchemy", "asyncpg", "alembic", "celery", "kombu", "redis",
    "fastapi", "starlette", "flask", "telethon", "boto3", "config",
}


def test_importing_extraction_loads_nothing_forbidden():
    code = (
        "import json, sys\n"
        "import app.extraction, app.extraction.__main__\n"
        "print(json.dumps(sorted(sys.modules)))\n"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True,
    ).stdout
    loaded = json.loads(out)

    forbidden = sorted(m for m in loaded if m.split(".")[0] in FORBIDDEN)
    other_app = sorted(
        m for m in loaded
        if m.startswith("app.") and not (m == "app.extraction" or m.startswith("app.extraction."))
    )
    assert forbidden == [], f"app.extraction loads {forbidden}"
    assert other_app == [], f"app.extraction loads other app modules: {other_app}"


def _imports(tree: ast.AST):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield node.lineno, alias.name
        elif isinstance(node, ast.ImportFrom):
            if node.level:  # relative: stays inside the package
                continue
            yield node.lineno, node.module


def test_extraction_imports_only_stdlib_and_allowlist():
    bad = []
    files = sorted(PACKAGE.rglob("*.py"))
    assert files, "app/extraction not found"
    for path in files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for lineno, name in _imports(tree):
            top = name.split(".")[0]
            if top in sys.stdlib_module_names or top in ALLOWED_THIRD_PARTY or top == "__future__":
                continue
            if name == "app.extraction" or name.startswith("app.extraction."):
                continue
            bad.append(f"{path.relative_to(ROOT)}:{lineno} imports {name}")
    assert bad == []
