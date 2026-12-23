"""
Integration tests for metadata_service.ingest_result: saving an ExtractionResult.

Results are built by hand, so exiftool isn't needed. Uses the real test Postgres.
"""
import hashlib

import pytest
from sqlalchemy import func, select

pytestmark = pytest.mark.integration

from app.extraction import ExtractionResult, MetadataVariant
from app.models.file_submission import FileSubmission
from app.models.filter_criteria import FilterCriteria
from app.models.metadata_record import MetadataRecord
from app.models.project import Project
from app.services import metadata_service
from app.services.metadata_service import SourceInfo, ingest_result, process_single_file
from app.services.storage import LocalFileStore


def make_result(content: bytes = b"pdf bytes", rollback_author: str | None = "Old Author") -> ExtractionResult:
    variants = [MetadataVariant(variant="original", metadata={
        "File": {"FileName": "doc.pdf", "MIMEType": "application/pdf", "FileType": "PDF"},
        "PDF": {"Author": "New Author", "PDFVersion": "1.7"},
    })]
    if rollback_author:
        variants.append(MetadataVariant(variant="rollback", metadata={
            "File": {"FileName": "doc.pdf", "MIMEType": "application/pdf"},
            "PDF": {"Author": rollback_author},
        }))
    return ExtractionResult(
        file_name="doc.pdf",
        file_size=len(content),
        sha256=hashlib.sha256(content).hexdigest(),
        exiftool_version="13.25",
        variants=variants,
    )


@pytest.fixture
async def project(db):
    p = Project(name="Ingest")
    db.add(p)
    await db.flush()
    return p


@pytest.fixture
def store(tmp_path, monkeypatch):
    store = LocalFileStore(tmp_path / "retained")
    monkeypatch.setattr(metadata_service, "get_file_store", lambda: store)
    return store


async def _records(db, submission_id):
    return (await db.execute(
        select(MetadataRecord)
        .where(MetadataRecord.submission_id == submission_id)
        .order_by(MetadataRecord.id)
    )).scalars().all()


async def test_saves_submission_and_every_variant(db, project, store):
    source = SourceInfo(
        submission_mode="crawl", source_url="https://example.test/doc.pdf",
        http_etag='"abc"', http_last_modified="Tue, 01 Dec 2026 00:00:00 GMT",
        original_path="/tmp/doc.pdf",
    )
    out = await ingest_result(db, project.id, make_result(), source, task_id=None)

    assert out["skipped_duplicate"] is False
    assert out["records_created"] == 2
    sub = await db.get(FileSubmission, out["submission_id"])
    assert (sub.project_id, sub.original_filename, sub.mime_type) == (project.id, "doc.pdf", "application/pdf")
    assert (sub.submission_mode, sub.source_url, sub.http_etag, sub.http_last_modified, sub.original_path) == (
        "crawl", "https://example.test/doc.pdf", '"abc"', "Tue, 01 Dec 2026 00:00:00 GMT", "/tmp/doc.pdf",
    )
    assert sub.file_hash_sha256 == hashlib.sha256(b"pdf bytes").hexdigest()
    assert sub.retained is False and sub.retained_path is None

    recs = await _records(db, sub.id)
    assert [(r.pdf_variant, r.author, r.exiftool_version) for r in recs] == [
        ("original", "New Author", "13.25"), ("rollback", "Old Author", "13.25"),
    ]
    assert recs[0].pdf_version == "1.7"


async def test_duplicate_in_project_is_skipped_and_not_retained(db, project, store, tmp_path):
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"pdf bytes")
    first = await ingest_result(db, project.id, make_result(), retain_from=f)
    second = await ingest_result(db, project.id, make_result(), retain_from=f)

    assert first["skipped_duplicate"] is False
    assert second == {
        "submission_id": None, "project_id": project.id, "original_filename": "doc.pdf",
        "submission_mode": "manual", "records_created": 0, "skipped_duplicate": True,
    }
    assert sorted(p.name for p in (store.root / str(project.id)).iterdir()) == ["doc.pdf"]
    count = await db.scalar(select(func.count()).select_from(FileSubmission))
    assert count == 1


async def test_same_file_in_another_project_is_saved(db, project):
    other = Project(name="Other")
    db.add(other)
    await db.flush()
    await ingest_result(db, project.id, make_result())
    out = await ingest_result(db, other.id, make_result())
    assert out["skipped_duplicate"] is False


async def test_retain_from_puts_file_in_store(db, project, store, tmp_path):
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"pdf bytes")

    out = await ingest_result(db, project.id, make_result(), retain_from=f)

    sub = await db.get(FileSubmission, out["submission_id"])
    assert sub.retained is True
    assert store.open(sub.retained_path).read() == b"pdf bytes"


async def test_filters_apply_per_variant(db, project):
    flt = FilterCriteria(name="Old", filter_type="keyword", value="Old Author", is_active=True)
    db.add(flt)
    await db.flush()

    out = await ingest_result(db, project.id, make_result())

    original, rollback = await _records(db, out["submission_id"])
    assert original.interesting is False
    assert rollback.interesting is True


async def test_process_single_file_skips_duplicates_before_extracting(db, project, tmp_path, monkeypatch):
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"pdf bytes")
    await ingest_result(db, project.id, make_result())

    def no_extract(*args, **kwargs):
        raise AssertionError("exiftool ran on a duplicate")
    monkeypatch.setattr(metadata_service, "extract_file", no_extract)

    out = await process_single_file(db, project.id, str(f), submission_mode="crawl")
    assert out["skipped_duplicate"] is True
    assert out["submission_mode"] == "crawl"


async def test_process_single_file_passes_source_and_retention(db, project, store, tmp_path, monkeypatch):
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"pdf bytes")
    seen = {}

    def fake_extract(path, pdf_mode, sha256):
        seen.update(path=path, pdf_mode=pdf_mode, sha256=sha256)
        return make_result()
    monkeypatch.setattr(metadata_service, "extract_file", fake_extract)

    out = await process_single_file(
        db, project.id, str(f), retain_file_opt=True, pdf_mode=False,
        submission_mode="telegram", source_url="https://t.me/c/1",
    )

    assert seen == {"path": f, "pdf_mode": False, "sha256": hashlib.sha256(b"pdf bytes").hexdigest()}
    sub = await db.get(FileSubmission, out["submission_id"])
    assert (sub.submission_mode, sub.source_url, sub.original_path) == ("telegram", "https://t.me/c/1", str(f))
    assert store.open(sub.retained_path).read() == b"pdf bytes"
