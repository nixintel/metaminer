"""
Unit tests for app/extraction/files.py and app/services/storage.py

Uses pytest's tmp_path for the local store and moto's in-memory S3 for the S3 store,
so no real paths from config and no network are touched.
"""
import pytest

from app.extraction.files import delete_file_safe, make_temp_copy
from app.extraction.settings import get_settings
from app.services.storage import LocalFileStore, S3FileStore, StorageError

pytestmark = pytest.mark.unit


class TestDeleteFileSafe:
    def test_deletes_existing_file(self, tmp_path):
        f = tmp_path / "to_delete.txt"
        f.write_bytes(b"content")
        delete_file_safe(f)
        assert not f.exists()

    def test_silently_ignores_missing_file(self, tmp_path):
        # Should not raise any exception
        delete_file_safe(tmp_path / "nonexistent.txt")

    def test_accepts_string_path(self, tmp_path):
        f = tmp_path / "file.txt"
        f.write_bytes(b"x")
        delete_file_safe(str(f))
        assert not f.exists()


class TestLocalFileStore:
    def test_copies_file_to_project_subdirectory(self, tmp_path):
        retained_base = tmp_path / "retained"
        src = tmp_path / "source.pdf"
        src.write_bytes(b"PDF content")

        ref = LocalFileStore(retained_base).put(src, project_id=7, name="source.pdf")

        dest = retained_base / "7" / "source.pdf"
        assert ref == str(dest)  # the ref is the absolute path, as retained_path always was
        assert dest.read_bytes() == b"PDF content"

    def test_original_file_still_exists_after_put(self, tmp_path):
        # put is a copy, not a move
        src = tmp_path / "source.pdf"
        src.write_bytes(b"content")
        LocalFileStore(tmp_path / "retained").put(src, project_id=1, name="source.pdf")
        assert src.exists()

    def test_name_collision_appends_hash_suffix(self, tmp_path):
        store = LocalFileStore(tmp_path / "retained")
        src1 = tmp_path / "a.pdf"
        src2 = tmp_path / "b.pdf"
        src1.write_bytes(b"file one content")
        src2.write_bytes(b"file two content")

        ref1 = store.put(src1, project_id=1, name="report.pdf")
        ref2 = store.put(src2, project_id=1, name="report.pdf")

        assert ref1 != ref2  # second file gets a hash suffix to avoid collision
        assert store.open(ref1).read() == b"file one content"
        assert store.open(ref2).read() == b"file two content"

    def test_creates_project_subdirectory_if_missing(self, tmp_path):
        retained_base = tmp_path / "retained"
        src = tmp_path / "file.pdf"
        src.write_bytes(b"data")
        LocalFileStore(retained_base).put(src, project_id=99, name="file.pdf")
        assert (retained_base / "99").is_dir()

    def test_name_cannot_leave_the_project_folder(self, tmp_path):
        retained_base = tmp_path / "retained"
        src = tmp_path / "file.pdf"
        src.write_bytes(b"data")
        ref = LocalFileStore(retained_base).put(src, project_id=1, name="../../evil.pdf")
        assert ref == str(retained_base / "1" / "evil.pdf")

    def test_open_and_delete(self, tmp_path):
        store = LocalFileStore(tmp_path / "retained")
        src = tmp_path / "file.pdf"
        src.write_bytes(b"data")
        ref = store.put(src, project_id=1, name="file.pdf")

        with store.open(ref) as f:
            assert f.read() == b"data"
        store.delete(ref)
        store.delete(ref)  # already gone: not an error
        with pytest.raises(FileNotFoundError):
            store.open(ref)

    def test_refs_outside_the_root_are_refused(self, tmp_path):
        store = LocalFileStore(tmp_path / "retained")
        outside = tmp_path / "secret.txt"
        outside.write_bytes(b"secret")
        for ref in (str(outside), str(tmp_path / "retained" / ".." / "secret.txt"), "s3://b/k"):
            with pytest.raises(StorageError):
                store.open(ref)
            with pytest.raises(StorageError):
                store.delete(ref)
        assert outside.exists()


class TestS3FileStore:
    @pytest.fixture
    def s3(self, monkeypatch):
        moto = pytest.importorskip("moto")
        import boto3
        for var in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
            monkeypatch.setenv(var, "testing")
        with moto.mock_aws():
            client = boto3.client("s3", region_name="us-east-1")
            client.create_bucket(Bucket="retained-bucket")
            yield client

    def test_put_open_delete(self, tmp_path, s3):
        store = S3FileStore("retained-bucket", "retained/", client=s3)
        src = tmp_path / "my report.pdf"
        src.write_bytes(b"PDF content")

        ref = store.put(src, project_id=7, name="my report.pdf")

        assert ref.startswith("s3://retained-bucket/retained/7/")
        assert " " not in ref
        assert store.open(ref).read() == b"PDF content"
        store.delete(ref)
        assert s3.list_objects_v2(Bucket="retained-bucket").get("KeyCount") == 0

    def test_same_name_different_content_kept_apart(self, tmp_path, s3):
        store = S3FileStore("retained-bucket", client=s3)
        src1, src2 = tmp_path / "a.pdf", tmp_path / "b.pdf"
        src1.write_bytes(b"one")
        src2.write_bytes(b"two")

        ref1 = store.put(src1, project_id=1, name="report.pdf")
        ref2 = store.put(src2, project_id=1, name="report.pdf")

        assert ref1 != ref2
        assert store.open(ref1).read() == b"one"
        assert store.open(ref2).read() == b"two"

    def test_refs_from_elsewhere_are_refused(self, s3):
        store = S3FileStore("retained-bucket", client=s3)
        for ref in ("s3://other-bucket/k", "/app/data/retained_files/1/a.pdf"):
            with pytest.raises(StorageError):
                store.open(ref)


class TestMakeTempCopy:
    @pytest.fixture
    def temp_dir(self, tmp_path, monkeypatch):
        temp_dir = tmp_path / "temp"
        monkeypatch.setattr(get_settings(), "TEMP_DIR", temp_dir)
        return temp_dir

    def test_creates_copy_in_temp_dir(self, tmp_path, temp_dir):
        src = tmp_path / "original.pdf"
        src.write_bytes(b"PDF bytes")

        dest = make_temp_copy(src)

        assert dest.exists()
        assert dest.parent == temp_dir
        assert dest.read_bytes() == b"PDF bytes"

    def test_suffix_appended_to_filename(self, tmp_path, temp_dir):
        src = tmp_path / "doc.pdf"
        src.write_bytes(b"content")

        dest = make_temp_copy(src, suffix="_rollback_work")

        assert "_rollback_work" in dest.name
        assert dest.suffix == ".pdf"

    def test_filename_includes_hash_fragment(self, tmp_path, temp_dir):
        src = tmp_path / "doc.pdf"
        src.write_bytes(b"content")

        dest = make_temp_copy(src)

        # Filename should be: stem_<8-char-hash>.ext
        assert dest.stem != "doc"  # hash fragment appended
