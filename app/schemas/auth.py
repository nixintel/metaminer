from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field


class LoginRequest(BaseModel):
    email: str = Field(max_length=320)
    password: str = Field(max_length=1024)


class UserResponse(BaseModel):
    id: int
    email: str
    role: Literal["admin", "user"]
    is_active: bool
    created_at: datetime
    last_login_at: datetime | None = None

    model_config = {"from_attributes": True}


class LoginResponse(BaseModel):
    token: str
    expires_at: datetime
    user: UserResponse


class PasswordChange(BaseModel):
    current_password: str = Field(max_length=1024)
    new_password: str = Field(max_length=1024)


class UserCreate(BaseModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(max_length=1024)
    role: Literal["admin", "user"] = "user"


class UserUpdate(BaseModel):
    role: Literal["admin", "user"] | None = None
    is_active: bool | None = None
    password: str | None = Field(default=None, max_length=1024)


class MemberResponse(BaseModel):
    user_id: int
    email: str
    role: Literal["owner", "editor", "viewer"]
    created_at: datetime


class MemberAdd(BaseModel):
    email: str = Field(max_length=320)
    role: Literal["editor", "viewer"]


class MemberUpdate(BaseModel):
    role: Literal["editor", "viewer"]


class OwnershipTransfer(BaseModel):
    user_id: int
