"""
`python -m app.extraction` works with only exiftool: the database and Redis
settings point nowhere, and it still prints a valid ExtractionResult per file.

CI also runs it in the built image with networking switched off.
"""
import hashlib
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from app.extraction import ExtractionResult
from tests.exiftool.test_stay_open import make_pdf, make_png

pytestmark = [
    pytest.mark.local,
    pytest.mark.skipif(shutil.which("exiftool") is None, reason="exiftool not installed"),
]

ROOT = Path(__file__).resolve().parents[2]


def run_cli(*args, tmp_path):
    env = {
        **os.environ,
        "DATABASE_URL": "postgresql+asyncpg://nobody:nothing@127.0.0.1:1/none",
        "REDIS_URL": "redis://127.0.0.1:1/0",
        "TEMP_DIR": str(tmp_path / "temp"),
    }
    return subprocess.run(
        [sys.executable, "-m", "app.extraction", *map(str, args)],
        cwd=ROOT, env=env, capture_output=True, text=True, timeout=60,
    )


def test_cli_prints_one_result_per_file(tmp_path):
    png = make_png(tmp_path / "pic.png", "Ann Example")
    pdf = make_pdf(tmp_path / "doc.pdf", "Original Author")
    subprocess.run(["exiftool", "-overwrite_original", "-PDF:Author=Changed Author", str(pdf)],
                   check=True, capture_output=True)

    proc = run_cli("--pdf-mode", "on", png, pdf, tmp_path=tmp_path)

    assert proc.returncode == 0, proc.stderr
    png_result, pdf_result = (ExtractionResult.model_validate_json(l) for l in proc.stdout.splitlines())
    assert png_result.sha256 == hashlib.sha256(png.read_bytes()).hexdigest()
    assert png_result.variants[0].variant is None
    assert png_result.variants[0].metadata["PNG"]["Author"] == "Ann Example"
    assert [v.variant for v in pdf_result.variants] == ["original", "rollback"]
    assert pdf_result.variants[0].metadata["PDF"]["Author"] == "Changed Author"
    assert pdf_result.variants[1].metadata["PDF"]["Author"] == "Original Author"


def test_cli_reports_missing_files(tmp_path):
    png = make_png(tmp_path / "pic.png", "Ann")
    proc = run_cli(png, tmp_path / "nope.png", tmp_path=tmp_path)
    assert proc.returncode == 1
    assert len(proc.stdout.splitlines()) == 1
    assert "nope.png" in proc.stderr
