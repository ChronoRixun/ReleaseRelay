from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .config import BASE_DIR, load_config, save_config
from .db import Database
from .github_client import GitHubClient, human_bytes, match_asset_filters, normalize_slug
from .models import (
    AuthCredentialsRequest,
    BotLoginRequest,
    CreateRepoRequest,
    MirrorReleaseRequest,
    PreviewRepoRequest,
    SettingsUpdate,
    UpdateRepoRequest,
    UserAuthStartRequest,
    UserAuthVerifyRequest,
)
from telethon.utils import get_peer_id

from .mtproto import TelegramRelay, normalize_target
from .pipeline import ReleasePipeline, format_release_header_html

FRONTEND_DIR = BASE_DIR / "frontend"
ALLOWED_HOSTS = {"127.0.0.1", "localhost", "::1"}

db = Database()
gh = GitHubClient()
tg = TelegramRelay()
pipeline = ReleasePipeline(db, gh, tg)


def _is_local_host(host_header: str | None) -> bool:
    if not host_header:
        return True
    hostname = host_header.split(":")[0].strip("[]").lower()
    return hostname in ALLOWED_HOSTS


def _is_local_origin(origin_header: str | None) -> bool:
    if not origin_header:
        return True
    parsed = urlparse(origin_header)
    return (parsed.hostname or "").lower() in ALLOWED_HOSTS


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await db.connect()
    await gh.start()
    await tg.startup()
    await pipeline.start()
    yield
    await pipeline.stop()
    await tg.shutdown()
    await gh.close()
    await db.close()


app = FastAPI(title="ReleaseRelay", version="1.0.0", lifespan=lifespan)


@app.middleware("http")
async def localhost_guard(request: Request, call_next):
    # Prevent DNS rebinding & cross-site browser triggers against local API
    if not _is_local_host(request.headers.get("host")):
        return JSONResponse({"detail": "Rejected non-local Host header"}, status_code=403)
    if not _is_local_origin(request.headers.get("origin")):
        return JSONResponse({"detail": "Rejected cross-site Origin header"}, status_code=403)
    return await call_next(request)


if FRONTEND_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=str(FRONTEND_DIR)), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(str(FRONTEND_DIR / "index.html"))


@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {"status": "ok", "account": tg.status(), "github": gh.rate_limit}


# ---------- Settings ----------

@app.get("/api/settings")
async def get_settings() -> dict[str, Any]:
    cfg = load_config()
    masked = dict(cfg)
    for secret in ("api_hash", "bot_token", "github_token"):
        val = str(cfg.get(secret) or "")
        masked[f"has_{secret}"] = bool(val)
        masked[f"{secret}_preview"] = f"{val[:4]}…{val[-4:]}" if len(val) >= 10 else ("***" if val else "")
        masked.pop(secret, None)
    return masked


@app.put("/api/settings")
async def update_settings(req: SettingsUpdate) -> dict[str, Any]:
    updates = {k: v for k, v in req.model_dump().items() if v is not None}
    save_config(updates)
    if "poll_enabled" in updates or "poll_interval_seconds" in updates:
        pipeline.wake_poller()
    await pipeline.emit_event("info", f"Updated settings: {', '.join(updates.keys())}")
    return await get_settings()


# ---------- Telegram Auth (Both User & Bot MTProto) ----------

@app.get("/api/auth/status")
async def auth_status() -> dict[str, Any]:
    return tg.status()


@app.post("/api/auth/credentials")
async def auth_credentials(req: AuthCredentialsRequest) -> dict[str, Any]:
    try:
        st = await tg.configure_credentials(req.api_id, req.api_hash, req.auth_mode)
        await pipeline.emit_event("info", f"Saved Telegram API credentials ({req.auth_mode} mode)")
        return st
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/auth/bot")
async def auth_bot(req: BotLoginRequest) -> dict[str, Any]:
    try:
        st = await tg.login_bot(req.api_id, req.api_hash, req.bot_token)
        bot_name = (st.get("identity") or {}).get("username") or "bot"
        await pipeline.emit_event("info", f"Connected Telegram Bot @{bot_name} via MTProto (2 GB upload cap)")
        return st
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/auth/user/start")
async def auth_user_start(req: UserAuthStartRequest) -> dict[str, Any]:
    try:
        res = await tg.start_user_login(req.phone)
        digits = "".join(ch for ch in req.phone if ch.isdigit())
        await pipeline.emit_event("info", f"Sent Telegram login code to phone ending …{digits[-2:]}")
        return res
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/auth/user/verify")
async def auth_user_verify(req: UserAuthVerifyRequest) -> dict[str, Any]:
    try:
        res = await tg.verify_user_login(req.code, req.password)
        if res.get("step") == "authorized":
            ident = res["status"].get("identity") or {}
            await pipeline.emit_event("info", f"Signed in as Telegram user @{ident.get('username') or ident.get('first_name')}")
        return res
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/auth/logout")
async def auth_logout() -> dict[str, Any]:
    st = await tg.logout()
    await pipeline.emit_event("warn", "Signed out of Telegram session")
    return st


@app.get("/api/channels")
async def list_channels(refresh: bool = False) -> dict[str, Any]:
    return {"channels": await tg.list_channels(refresh=refresh), "is_bot": tg.is_bot}


@app.post("/api/channels/verify")
async def verify_channel(payload: dict[str, str]) -> dict[str, Any]:
    target = (payload.get("target") or "").strip()
    if not target:
        raise HTTPException(status_code=400, detail="Channel @username or -100... ID is required")
    try:
        ent, title = await tg.resolve_target(target)
        # Full ID (-100... for channels) so it can be stored and resolved again later
        ent_id = "me" if ent == "me" else str(get_peer_id(ent))
        if ent != "me":
            tg.remember_bot_channel(ent)
        return {"ok": True, "target": normalize_target(target), "resolved_id": ent_id, "title": title}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


# ---------- GitHub Repos & Live Filter Preview ----------

@app.post("/api/github/preview")
async def preview_repo(req: PreviewRepoRequest) -> dict[str, Any]:
    """Validate a GitHub repo and preview how include/exclude globs filter its latest releases."""
    try:
        slug = normalize_slug(req.slug)
        info = await gh.get_repo_info(slug)
        _, _, releases = await gh.fetch_releases(info["slug"], per_page=6)
        non_draft = [r for r in releases if not r.get("draft")]
        latest = non_draft[0] if non_draft else None
        matched, all_assets = ([], [])
        header_preview = ""
        if latest:
            matched, all_assets = match_asset_filters(
                latest.get("assets") or [],
                req.include_globs,
                req.exclude_globs,
            )
            header_preview = format_release_header_html(info["slug"], latest, matched, max_notes_chars=800)

        return {
            "repo": info,
            "release_count": len(non_draft),
            "latest_release": (
                {
                    "id": latest["id"],
                    "tag_name": latest.get("tag_name", ""),
                    "name": latest.get("name") or latest.get("tag_name", ""),
                    "is_prerelease": bool(latest.get("prerelease")),
                    "published_at": latest.get("published_at") or "",
                    "matched_count": len(matched),
                    "matched_human": human_bytes(sum(a["size"] for a in matched)),
                    "assets": all_assets,
                    "header_preview": header_preview,
                }
                if latest
                else None
            ),
            "rate_limit": gh.rate_limit,
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.get("/api/repos")
async def list_repos() -> dict[str, Any]:
    return {"repos": await db.list_repos()}


@app.post("/api/repos")
async def add_repo(req: CreateRepoRequest) -> dict[str, Any]:
    try:
        repo = await pipeline.add_repo(req)
        return {"repo": repo}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.patch("/api/repos/{repo_id}")
async def update_repo(repo_id: str, req: UpdateRepoRequest) -> dict[str, Any]:
    try:
        repo = await pipeline.update_repo(repo_id, req)
        return {"repo": repo}
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@app.delete("/api/repos/{repo_id}")
async def delete_repo(repo_id: str) -> dict[str, Any]:
    await pipeline.delete_repo(repo_id)
    return {"deleted": repo_id}


@app.get("/api/repos/{repo_id}/releases")
async def repo_releases(repo_id: str) -> dict[str, Any]:
    try:
        return await pipeline.list_repo_releases_live(repo_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@app.post("/api/repos/{repo_id}/poll")
async def poll_one_repo(repo_id: str) -> dict[str, Any]:
    try:
        return await pipeline.poll_single_repo_by_id(repo_id)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@app.post("/api/repos/{repo_id}/mirror")
async def mirror_release(repo_id: str, req: MirrorReleaseRequest) -> dict[str, Any]:
    try:
        run = await pipeline.trigger_manual_mirror(repo_id, req)
        return {"run": run}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


# ---------- Watcher Control & History ----------

@app.post("/api/watcher/poll")
async def poll_all() -> dict[str, Any]:
    return await pipeline.poll_all_now()


@app.post("/api/watcher/toggle")
async def toggle_watcher(payload: dict[str, bool]) -> dict[str, Any]:
    enabled = bool(payload.get("enabled", False))
    save_config({"poll_enabled": enabled})
    pipeline.wake_poller()
    await pipeline.emit_event("info", f"Auto-watcher {'ENABLED' if enabled else 'PAUSED'}")
    return {"poll_enabled": enabled}


@app.get("/api/runs")
async def list_runs(limit: int = 60) -> dict[str, Any]:
    return {"runs": await db.list_mirror_runs(limit=limit, include_seen=False)}


@app.get("/api/events")
async def list_events(limit: int = 120) -> dict[str, Any]:
    return {"events": await db.list_events(limit=limit)}


# ---------- Live WebSocket Telemetry ----------

@app.websocket("/ws/telemetry")
async def ws_telemetry(ws: WebSocket) -> None:
    if not _is_local_host(ws.headers.get("host")) or not _is_local_origin(ws.headers.get("origin")):
        await ws.close(code=1008)
        return
    await ws.accept()
    pipeline.register_ws(ws)
    try:
        await ws.send_json(await pipeline.build_snapshot())
        await ws.send_json({"type": "events_init", "events": await db.list_events(limit=100)})
        while True:
            msg = await ws.receive_text()
            if msg == "ping":
                await ws.send_text("pong")
    except WebSocketDisconnect:
        pass
    finally:
        pipeline.unregister_ws(ws)
