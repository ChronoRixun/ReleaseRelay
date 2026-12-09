from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

BASE_DIR = Path(__file__).resolve().parent.parent
# RELEASERELAY_DATA_DIR lets tests (or a second instance) use separate data
DATA_DIR = Path(os.environ.get("RELEASERELAY_DATA_DIR") or (BASE_DIR / "data")).resolve()
DOWNLOAD_DIR = DATA_DIR / "downloads"
USER_SESSION_PATH = DATA_DIR / "releaserelay_user"
BOT_SESSION_PATH = DATA_DIR / "releaserelay_bot"
DB_PATH = DATA_DIR / "releaserelay.db"
CONFIG_PATH = DATA_DIR / "config.json"

DATA_DIR.mkdir(parents=True, exist_ok=True)
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

CHUNK_SIZE = 512 * 1024  # 512 KiB MTProto max chunk
BIG_FILE_THRESHOLD = 10 * 1024 * 1024  # 10 MiB
FREE_MAX_BYTES = 4000 * CHUNK_SIZE      # ~2,000 MiB (bots & standard users)
PREMIUM_MAX_BYTES = 8000 * CHUNK_SIZE   # ~4,000 MiB (Premium users)

DEFAULT_CONFIG: dict[str, Any] = {
    "auth_mode": "user",  # "user" or "bot"
    "api_id": None,
    "api_hash": "",
    "bot_token": "",
    "phone": "",
    "github_token": "",
    "default_channel_id": "me",
    "default_channel_title": "Saved Messages",
    "poll_enabled": False,
    "poll_interval_seconds": 300,
    "upload_workers": 8,
    "max_total_sockets": 12,
    "post_cooldown_s": 2.5,
    "max_notes_chars": 2800,
    "keep_downloads": False,
}


def load_config() -> dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_PATH.is_file():
        try:
            raw = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                cfg.update(raw)
        except Exception:
            pass
    # Optional env overrides for headless/Docker deployments
    if os.environ.get("TG_API_ID") and not cfg.get("api_id"):
        try:
            cfg["api_id"] = int(os.environ["TG_API_ID"])
        except ValueError:
            pass
    if os.environ.get("TG_API_HASH") and not cfg.get("api_hash"):
        cfg["api_hash"] = os.environ["TG_API_HASH"]
    if os.environ.get("TG_BOT_TOKEN") and not cfg.get("bot_token"):
        cfg["bot_token"] = os.environ["TG_BOT_TOKEN"]
    if os.environ.get("GITHUB_TOKEN") and not cfg.get("github_token"):
        cfg["github_token"] = os.environ["GITHUB_TOKEN"]
    return cfg


def save_config(updates: dict[str, Any]) -> dict[str, Any]:
    cfg = load_config()
    cfg.update(updates)
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    return cfg
