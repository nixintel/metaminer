"""
The shared -stay_open exiftool gives the same results as one exiftool run per
file, recovers from hangs and crashes, and is safe across threads and forks.

Needs the exiftool binary (installed in the Docker image and in CI).
"""
import json
import multiprocessing
import os
import shutil
import struct
import subprocess
import sys
import threading
import time
import zipfile
import zlib

import pytest

from app.extraction import exiftool as ex
from app.extraction.pdf import extract_pdf_both_variants

pytestmark = [
    pytest.mark.local,
    pytest.mark.skipif(shutil.which("exiftool") is None, reason="exiftool not installed"),
]


# --- sample files ------------------------------------------------------------

def make_png(path, author: str):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    path.write_bytes(
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 0, 0, 0, 0))
        + chunk(b"tEXt", b"Author\0" + author.encode("latin-1"))
        + chunk(b"IDAT", zlib.compress(b"\x00\x00"))
        + chunk(b"IEND", b"")
    )
    return path


def make_pdf(path, author: str):
    objs = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 100] >>",
        f"<< /Author ({author}) >>".encode(),
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for i, body in enumerate(objs, 1):
        offsets.append(len(out))
        out += f"{i} 0 obj\n".encode() + body + b"\nendobj\n"
    xref = len(out)
    out += f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode()
    out += b"".join(f"{o:010d} 00000 n \n".encode() for o in offsets)
    out += (f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R /Info 4 0 R >>\n"
            f"startxref\n{xref}\n%%EOF\n").encode()
    path.write_bytes(bytes(out))
    return path


def make_docx(path, creator: str):
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/word/document.xml" ContentType="application/'
            'vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>'
            '<Override PartName="/docProps/core.xml" ContentType="application/'
            'vnd.openxmlformats-package.core-properties+xml"/></Types>')
        z.writestr("word/document.xml",
            '<?xml version="1.0"?><w:document xmlns:w="http://schemas.openxmlformats.org/'
            'wordprocessingml/2006/main"><w:body/></w:document>')
        z.writestr("docProps/core.xml",
            '<?xml version="1.0" encoding="UTF-8"?><cp:coreProperties '
            'xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" '
            f'xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:creator>{creator}</dc:creator>'
            '</cp:coreProperties>')
    return path


@pytest.fixture
def samples(tmp_path):
    return [
        make_png(tmp_path / "photo.png", "Png Author"),
        make_pdf(tmp_path / "report.pdf", "Pdf Author"),
        make_docx(tmp_path / "letter.docx", "Docx Author"),
        make_pdf(tmp_path / "résumé ✓.pdf", "Unicode Name"),
    ]


def one_shot(path) -> dict:
    """The old behaviour: a fresh exiftool process per file."""
    out = subprocess.run(["exiftool", "-json", "-a", "-u", "-g", str(path)],
                         capture_output=True, text=True, check=True)
    return json.loads(out.stdout)[0]


def _comparable(meta: dict) -> dict:
    meta = json.loads(json.dumps(meta))
    meta.get("File", {}).pop("FileAccessDate", None)  # reading a file can change it
    return meta


# --- behaviour matches one run per file --------------------------------------

def test_same_metadata_as_one_exiftool_per_file(samples):
    for path in samples:
        assert _comparable(ex.extract_metadata(path)) == _comparable(one_shot(path)), path.name


def test_expected_fields_are_read(samples):
    png, pdf, docx, unicode_pdf = (ex.extract_metadata(p) for p in samples)
    assert png["PNG"]["Author"] == "Png Author"
    assert pdf["PDF"]["Author"] == "Pdf Author"
    assert docx["XMP"]["Creator"] == "Docx Author"
    assert docx["File"]["FileType"] == "DOCX"
    assert unicode_pdf["PDF"]["Author"] == "Unicode Name"


def test_missing_file_reports_error_status(tmp_path):
    result = ex.run_exiftool(["-json", str(tmp_path / "nope.pdf")])
    assert result.returncode != 0
    assert "File not found" in result.stderr


def test_missing_file_raises(tmp_path, monkeypatch):
    monkeypatch.setattr(ex.extract_metadata.retry, "sleep", lambda s: None)
    with pytest.raises(ex.ExiftoolError, match="exited"):
        ex.extract_metadata(tmp_path / "nope.pdf")


def test_pdf_rollback_still_recovers_previous_version(tmp_path, monkeypatch):
    from app.extraction.settings import get_settings
    monkeypatch.setattr(get_settings(), "TEMP_DIR", tmp_path / "temp")  # default is /app/data/temp
    pdf = make_pdf(tmp_path / "edited.pdf", "Original Author")
    subprocess.run(["exiftool", "-overwrite_original", "-PDF:Author=Changed Author", str(pdf)],
                   check=True, capture_output=True)

    original, rollback = extract_pdf_both_variants(pdf)

    assert original["PDF"]["Author"] == "Changed Author"
    assert rollback is not None and rollback["PDF"]["Author"] == "Original Author"


def test_newline_in_argument_is_refused(tmp_path):
    with pytest.raises(ex.ExiftoolError, match="newline"):
        ex.run_exiftool(["-json", str(tmp_path / "a\nb.pdf")])


# --- one process, reused -----------------------------------------------------

def test_process_is_reused_and_faster(samples):
    path = samples[1]
    ex.extract_metadata(path)  # warm up
    pid = ex._exiftool.pid

    n = 20
    t0 = time.perf_counter()
    for _ in range(n):
        ex.extract_metadata(path)
    shared = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(n):
        one_shot(path)
    separate = time.perf_counter() - t0

    assert ex._exiftool.pid == pid
    print(f"\nper file: shared={shared / n * 1000:.1f} ms, one-shot={separate / n * 1000:.1f} ms")
    assert shared < separate / 3


def test_concurrent_threads_get_their_own_results(tmp_path):
    files = [make_pdf(tmp_path / f"f{i}.pdf", f"Author {i}") for i in range(8)]
    errors = []

    def worker(i):
        try:
            for _ in range(10):
                assert ex.extract_metadata(files[i])["PDF"]["Author"] == f"Author {i}"
        except Exception as e:  # pragma: no cover - reported below
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(len(files))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert errors == []


# --- recovery ----------------------------------------------------------------

def test_restarts_after_exiftool_dies(samples):
    tool = ex.StayOpenExiftool(timeout=10)
    try:
        assert tool.run(["-ver"]).returncode == 0
        first = tool.pid
        os.kill(first, 9)
        time.sleep(0.2)
        result = tool.run(["-json", str(samples[1])])
        assert result.returncode == 0
        assert tool.pid != first
    finally:
        tool.close()


def test_hang_times_out_and_kills_the_process(tmp_path):
    # A stand-in "exiftool" that reads commands and never answers.
    script = tmp_path / "hang.py"
    script.write_text("import sys, time\nsys.stdin.read()\ntime.sleep(600)\n")
    tool = ex.StayOpenExiftool(command=[sys.executable, str(script)], timeout=1)

    t0 = time.monotonic()
    with pytest.raises(ex.ExiftoolError, match="timed out"):
        tool.run(["-ver"])
    assert time.monotonic() - t0 < 5
    assert tool.pid is None  # killed; the next call starts a fresh process


def _child_pid(q):
    ex.run_exiftool(["-ver"])
    q.put(ex._exiftool.pid)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
# The parent has exiftool's reader threads running, which is the case under test.
@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded:DeprecationWarning")
def test_forked_child_starts_its_own_exiftool():
    ex.run_exiftool(["-ver"])
    parent_pid = ex._exiftool.pid

    ctx = multiprocessing.get_context("fork")
    q = ctx.Queue()
    p = ctx.Process(target=_child_pid, args=(q,))
    p.start()
    child_exiftool = q.get(timeout=30)
    p.join(timeout=30)

    assert child_exiftool != parent_pid
    assert ex._exiftool.pid == parent_pid
    assert ex.run_exiftool(["-ver"]).returncode == 0
