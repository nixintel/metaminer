"""
Unit tests for app.extraction.extract_file and ExtractionResult.

exiftool is mocked here; tests/exiftool runs the real thing.
"""
import hashlib

import pytest
from pydantic import ValidationError

from app.extraction import ExtractionResult, extract_file
from app.extraction import extract as extract_mod

pytestmark = pytest.mark.unit

META = {"File": {"FileType": "PNG", "MIMEType": "image/png"}, "PNG": {"Author": "Ann"}}
PDF_META = {"File": {"FileType": "PDF", "MIMEType": "application/pdf"}, "PDF": {"Author": "New"}}
ROLLBACK_META = {"File": {"FileType": "PDF"}, "PDF": {"Author": "Old"}}


@pytest.fixture
def fake_exiftool(monkeypatch):
    calls = {"extract": 0, "pdf": 0}

    def extract_metadata(path):
        calls["extract"] += 1
        return META

    def both(path):
        calls["pdf"] += 1
        return PDF_META, calls.get("rollback", ROLLBACK_META)

    monkeypatch.setattr(extract_mod, "extract_metadata", extract_metadata)
    monkeypatch.setattr(extract_mod, "extract_pdf_both_variants", both)
    monkeypatch.setattr(extract_mod, "get_exiftool_version", lambda: "13.25")
    return calls


def test_plain_file(tmp_path, fake_exiftool):
    f = tmp_path / "pic.png"
    f.write_bytes(b"not really a png")

    result = extract_file(f)

    assert result.file_name == "pic.png"
    assert result.file_size == len(b"not really a png")
    assert result.sha256 == hashlib.sha256(b"not really a png").hexdigest()
    assert result.exiftool_version == "13.25"
    assert [(v.variant, v.metadata) for v in result.variants] == [(None, META)]
    assert fake_exiftool == {"extract": 1, "pdf": 0}


def test_pdf_gets_original_and_rollback(tmp_path, fake_exiftool):
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"%PDF-1.4 ...")

    result = extract_file(f, pdf_mode=True)

    assert [(v.variant, v.metadata) for v in result.variants] == [
        ("original", PDF_META), ("rollback", ROLLBACK_META),
    ]


def test_pdf_without_rollback_has_one_variant(tmp_path, fake_exiftool):
    fake_exiftool["rollback"] = None
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"%PDF-1.4 ...")

    result = extract_file(f, pdf_mode=True)

    assert [v.variant for v in result.variants] == ["original"]


def test_pdf_mode_off_treats_pdf_as_plain(tmp_path, fake_exiftool):
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"%PDF-1.4 ...")

    result = extract_file(f, pdf_mode=False)

    assert [v.variant for v in result.variants] == [None]
    assert fake_exiftool == {"extract": 1, "pdf": 0}


def test_pdf_mode_default_comes_from_settings(tmp_path, fake_exiftool, monkeypatch):
    from app.extraction.settings import get_settings
    f = tmp_path / "doc.pdf"
    f.write_bytes(b"%PDF-1.4 ...")

    monkeypatch.setattr(get_settings(), "PDF_MODE_ENABLED", False)
    assert [v.variant for v in extract_file(f).variants] == [None]
    monkeypatch.setattr(get_settings(), "PDF_MODE_ENABLED", True)
    assert [v.variant for v in extract_file(f).variants] == ["original", "rollback"]


def test_given_hash_is_used(tmp_path, fake_exiftool):
    f = tmp_path / "pic.png"
    f.write_bytes(b"x")
    assert extract_file(f, sha256="a" * 64).sha256 == "a" * 64


def test_missing_file(tmp_path, fake_exiftool):
    with pytest.raises(FileNotFoundError):
        extract_file(tmp_path / "nope.png")
    assert fake_exiftool["extract"] == 0


class TestExtractionResultSchema:
    def _valid(self, **over):
        data = {
            "schema_version": 1,
            "file_name": "a.png",
            "file_size": 3,
            "sha256": "0" * 64,
            "exiftool_version": "13.25",
            "variants": [{"variant": None, "metadata": META}],
        }
        data.update(over)
        return data

    def test_json_round_trip(self):
        result = ExtractionResult.model_validate(self._valid())
        assert ExtractionResult.model_validate_json(result.model_dump_json()) == result

    def test_schema_version_defaults_to_1(self):
        data = self._valid()
        del data["schema_version"]
        assert ExtractionResult.model_validate(data).schema_version == 1

    @pytest.mark.parametrize("over", [
        {"schema_version": 2},
        {"sha256": "XYZ"},
        {"sha256": "A" * 64},
        {"file_size": -1},
        {"file_size": 2**31},
        {"file_name": ""},
        {"file_name": "a" * 513},
        {"exiftool_version": "1" * 21},
        {"variants": []},
        {"variants": [{"variant": "original", "metadata": {}}] * 3},
        {"variants": [{"variant": "sneaky", "metadata": {}}]},
        {"variants": [{"variant": None, "metadata": {}, "extra": 1}]},
        {"project_id": 5},
    ])
    def test_rejects_bad_input(self, over):
        with pytest.raises(ValidationError):
            ExtractionResult.model_validate(self._valid(**over))
