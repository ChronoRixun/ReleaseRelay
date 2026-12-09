from __future__ import annotations

from typing import Literal, Optional
from pydantic import BaseModel, Field


class SettingsUpdate(BaseModel):
    github_token: Optional[str] = None
    default_channel_id: Optional[str] = None
    default_channel_title: Optional[str] = None
    poll_enabled: Optional[bool] = None
    poll_interval_seconds: Optional[int] = Field(default=None, ge=30, le=86400)
    upload_workers: Optional[int] = Field(default=None, ge=1, le=16)
    max_total_sockets: Optional[int] = Field(default=None, ge=2, le=20)
    post_cooldown_s: Optional[float] = Field(default=None, ge=0.5, le=30.0)
    max_notes_chars: Optional[int] = Field(default=None, ge=200, le=3800)
    keep_downloads: Optional[bool] = None


class AuthCredentialsRequest(BaseModel):
    api_id: int
    api_hash: str
    auth_mode: Literal["user", "bot"] = "user"


class BotLoginRequest(BaseModel):
    api_id: Optional[int] = None
    api_hash: Optional[str] = None
    bot_token: str


class UserAuthStartRequest(BaseModel):
    phone: str


class UserAuthVerifyRequest(BaseModel):
    code: str
    password: Optional[str] = None


class CreateRepoRequest(BaseModel):
    slug: str = Field(..., min_length=3, max_length=160)
    enabled: bool = True
    watch_stable: bool = True
    watch_prereleases: bool = True
    include_globs: str = ""
    exclude_globs: str = ""
    target_channel_id: str = ""
    target_channel_title: str = ""
    prerelease_channel_id: str = ""
    prerelease_channel_title: str = ""
    topic_id: Optional[int] = None
    verify_sha256: bool = True
    post_notes: bool = True
    initial_action: Literal["seed_only", "mirror_latest"] = "seed_only"


class UpdateRepoRequest(BaseModel):
    enabled: Optional[bool] = None
    watch_stable: Optional[bool] = None
    watch_prereleases: Optional[bool] = None
    include_globs: Optional[str] = None
    exclude_globs: Optional[str] = None
    target_channel_id: Optional[str] = None
    target_channel_title: Optional[str] = None
    prerelease_channel_id: Optional[str] = None
    prerelease_channel_title: Optional[str] = None
    topic_id: Optional[int] = None
    verify_sha256: Optional[bool] = None
    post_notes: Optional[bool] = None


class PreviewRepoRequest(BaseModel):
    slug: str
    include_globs: str = ""
    exclude_globs: str = ""


class MirrorReleaseRequest(BaseModel):
    github_release_id: int
    dry_run: bool = False
    force: bool = True
