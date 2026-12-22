import json
import os
import re
import uuid
from pathlib import Path

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile
from sqlalchemy.ext.asyncio import AsyncSession

from app.access import require_project
from app.auth import current_user, policy
from app.database import get_db
from app.models.task import Task
from app.models.user import User
from app.schemas.submission import ManualSubmit
from app.schemas.task import TaskResponse
from config import settings

router = APIRouter(prefix="/submissions", tags=["submissions"])

_UNSAFE_FILENAME_CHARS = re.compile(r'[\x00-\x1f<>:"/\\|?*]')
_CHUNK = 1024 * 1024


def _allowed_path(raw: str) -> Path:
    """Resolve a submitted path (following symlinks) and require it under MANUAL_SUBMIT_ROOTS."""
    if not settings.MANUAL_SUBMIT_ROOTS:
        raise HTTPException(status_code=403,
                            detail="Path submissions are disabled (MANUAL_SUBMIT_ROOTS is empty); "
                                   "upload the files instead")
    resolved = Path(raw).resolve(strict=False)
    for root in settings.MANUAL_SUBMIT_ROOTS:
        root = Path(root).resolve(strict=False)
        if resolved == root or root in resolved.parents:
            return resolved
    raise HTTPException(status_code=403, detail=f"Path is outside the allowed folders: {raw}")


async def _queue_manual(db: AsyncSession, user: User, project_id: int, paths: list[str],
                        retain_files: bool, pdf_mode: bool | None) -> Task:
    from app.workers.manual_tasks import run_manual_task

    task = Task(
        project_id=project_id,
        task_type="manual",
        created_by_user_id=user.id,
        config_json=json.dumps({"paths": paths, "retain_files": retain_files, "pdf_mode": pdf_mode}),
    )
    db.add(task)
    await db.flush()
    await db.refresh(task)
    celery_result = run_manual_task.delay(task.id, paths, project_id, retain_files, pdf_mode)
    task.celery_task_id = celery_result.id
    await db.flush()
    return task


@router.post("/manual", response_model=TaskResponse, status_code=202, dependencies=[policy("admin")])
async def submit_manual(body: ManualSubmit, db: AsyncSession = Depends(get_db),
                        user: User = Depends(current_user)):
    """Process files already on the server. Admins only, under MANUAL_SUBMIT_ROOTS."""
    await require_project(db, user, body.project_id, "editor")
    paths = [str(_allowed_path(p)) for p in body.paths]
    return await _queue_manual(db, user, body.project_id, paths, body.retain_files, body.pdf_mode)


def _safe_name(filename: str | None) -> str:
    # Folder uploads send a relative path as the filename: keep only the basename.
    name = (filename or "").replace("\\", "/").split("/")[-1]
    name = _UNSAFE_FILENAME_CHARS.sub("_", name).strip().strip(".")
    return name[:200] or "upload"


def _open_unique(directory: Path, name: str):
    """Create a new file for `name` in `directory`, adding a suffix on collision.

    Keeps the original name where possible: it appears in the extracted metadata,
    and exiftool relies on the extension.
    """
    stem, ext = os.path.splitext(name)
    candidate = name
    while True:
        path = directory / candidate
        try:
            return path, open(path, "xb")
        except FileExistsError:
            candidate = f"{stem}_{uuid.uuid4().hex[:8]}{ext}"


@router.post("/upload", response_model=TaskResponse, status_code=202,
             dependencies=[policy("project:editor")])
async def submit_upload(
    project_id: int = Form(...),
    retain_files: bool = Form(False),
    pdf_mode: bool | None = Form(None),
    files: list[UploadFile] = File(...),
    db: AsyncSession = Depends(get_db),
    user: User = Depends(current_user),
):
    """Upload files for extraction (multipart/form-data, field 'files', repeatable)."""
    await require_project(db, user, project_id, "editor")
    files = [f for f in files if f.filename]
    if not files:
        raise HTTPException(status_code=422, detail="No files uploaded")

    limit = settings.UPLOAD_MAX_MB * 1024 * 1024
    total = 0
    saved: list[Path] = []
    settings.TEMP_DIR.mkdir(parents=True, exist_ok=True)
    try:
        for upload in files:
            path, out = _open_unique(settings.TEMP_DIR, _safe_name(upload.filename))
            saved.append(path)
            with out:
                while chunk := await upload.read(_CHUNK):
                    total += len(chunk)
                    if total > limit:
                        raise HTTPException(status_code=413,
                                            detail=f"Upload exceeds {settings.UPLOAD_MAX_MB} MB")
                    out.write(chunk)
    except BaseException:
        for path in saved:
            path.unlink(missing_ok=True)
        raise

    return await _queue_manual(db, user, project_id, [str(p) for p in saved], retain_files, pdf_mode)
