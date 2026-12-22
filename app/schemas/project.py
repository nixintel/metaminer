from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class ProjectCreate(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    description: str | None = None


class ProjectUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=255)
    description: str | None = None


class ProjectResponse(BaseModel):
    id: int
    name: str
    description: str | None
    owner_id: int | None = None
    # The current user's role on this project ('admin' for admins who aren't members).
    my_role: Literal["owner", "editor", "viewer", "admin"] | None = None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}
