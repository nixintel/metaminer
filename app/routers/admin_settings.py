"""The admin settings panel: settings stored in the database, applied without a restart."""
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import current_user, policy
from app.database import get_db
from app.models.app_setting import AppSetting
from app.models.user import User
from app.services import runtime_settings as rs
from config import settings

router = APIRouter(tags=["settings"])


class SettingsPatch(BaseModel):
    values: dict[str, Any] = Field(min_length=1, max_length=len(rs.BY_KEY))


def _refused(e: rs.InvalidSettings) -> HTTPException:
    parts = [f"{rs.BY_KEY[k].label}: {msg}" if k in rs.BY_KEY else msg for k, msg in e.errors.items()]
    return HTTPException(status_code=422, detail="; ".join(parts))


def _panel(overrides: dict) -> dict:
    return {"sections": list(rs.SECTIONS), "settings": rs.describe(overrides)}


async def _apply_and_announce(db: AsyncSession, overrides: dict) -> dict:
    await db.commit()  # before announcing, so other processes read the new rows
    rs.apply(overrides)
    await rs.publish_change()
    return _panel(overrides)


@router.get("/admin/settings", dependencies=[policy("admin")])
async def get_panel(db: AsyncSession = Depends(get_db)):
    overrides = await rs.load_overrides(db)
    rs._apply_loaded(overrides)  # show what the database holds, even if a notice was missed
    return _panel(overrides)


@router.patch("/admin/settings", dependencies=[policy("admin")])
async def update_settings(body: SettingsPatch, db: AsyncSession = Depends(get_db),
                          me: User = Depends(current_user)):
    overrides = {**await rs.load_overrides(db), **body.values}
    try:
        new = rs.build(overrides)
    except rs.InvalidSettings as e:
        raise _refused(e)

    stored = new.model_dump(mode="json", include=set(body.values))
    for key in body.values:
        row = await db.get(AppSetting, key)
        if row is None:
            db.add(AppSetting(key=key, value=stored[key], updated_by_user_id=me.id))
        else:
            row.value, row.updated_by_user_id = stored[key], me.id
        overrides[key] = stored[key]
    return await _apply_and_announce(db, overrides)


@router.delete("/admin/settings/{key}", dependencies=[policy("admin")])
async def reset_setting(key: str, db: AsyncSession = Depends(get_db)):
    """Drop the panel value, going back to .env or the default."""
    if key not in rs.BY_KEY:
        raise HTTPException(status_code=404, detail="No such setting")
    overrides = await rs.load_overrides(db)
    overrides.pop(key, None)
    try:
        rs.build(overrides)
    except rs.InvalidSettings as e:
        raise _refused(e)
    row = await db.get(AppSetting, key)
    if row is not None:
        await db.delete(row)
    return await _apply_and_announce(db, overrides)


@router.get("/settings/limits", dependencies=[policy("authenticated")])
async def get_limits():
    """Values the GUI needs to enforce itself."""
    return {"upload_max_mb": settings.UPLOAD_MAX_MB}
