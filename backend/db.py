from __future__ import annotations

import json
import time
import uuid
from pathlib import Path
from typing import Any

import aiosqlite

from .config import DB_PATH


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS repos (
    id TEXT PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE COLLATE NOCASE,
    enabled INTEGER NOT NULL DEFAULT 1,
    watch_stable INTEGER NOT NULL DEFAULT 1,
    watch_prereleases INTEGER NOT NULL DEFAULT 1,
    include_globs TEXT NOT NULL DEFAULT '',
    exclude_globs TEXT NOT NULL DEFAULT '',
    target_channel_id TEXT NOT NULL DEFAULT '',
    target_channel_title TEXT NOT NULL DEFAULT '',
    prerelease_channel_id TEXT NOT NULL DEFAULT '',
    prerelease_channel_title TEXT NOT NULL DEFAULT '',
    topic_id INTEGER,
    verify_sha256 INTEGER NOT NULL DEFAULT 1,
    post_notes INTEGER NOT NULL DEFAULT 1,
    etag TEXT NOT NULL DEFAULT '',
    last_checked_at REAL,
    last_error TEXT,
    latest_seen_tag TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS mirrored_releases (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_id TEXT NOT NULL REFERENCES repos(id) ON DELETE CASCADE,
    repo_slug TEXT NOT NULL,
    github_release_id INTEGER NOT NULL,
    tag_name TEXT NOT NULL,
    release_name TEXT NOT NULL DEFAULT '',
    is_prerelease INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'queued',
    target_channel_id TEXT NOT NULL DEFAULT '',
    target_channel_title TEXT NOT NULL DEFAULT '',
    header_msg_id INTEGER,
    assets_json TEXT NOT NULL DEFAULT '[]',
    total_bytes INTEGER NOT NULL DEFAULT 0,
    transferred_bytes INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    dry_run INTEGER NOT NULL DEFAULT 0,
    published_at TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    completed_at REAL,
    updated_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_releases_repo_gh ON mirrored_releases(repo_id, github_release_id);
CREATE INDEX IF NOT EXISTS idx_releases_created ON mirrored_releases(created_at DESC);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_slug TEXT,
    level TEXT NOT NULL DEFAULT 'info',
    message TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_id ON events(id DESC);
"""


def _decode_repo(row: aiosqlite.Row) -> dict[str, Any]:
    d = dict(row)
    for key in ("enabled", "watch_stable", "watch_prereleases", "verify_sha256", "post_notes"):
        d[key] = bool(d[key])
    return d


def _decode_release(row: aiosqlite.Row) -> dict[str, Any]:
    d = dict(row)
    d["is_prerelease"] = bool(d["is_prerelease"])
    d["dry_run"] = bool(d["dry_run"])
    try:
        d["assets"] = json.loads(d.pop("assets_json") or "[]")
    except Exception:
        d["assets"] = []
    return d


class Database:
    def __init__(self, path: Path = DB_PATH) -> None:
        self.path = path
        self._conn: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.path))
        self._conn.row_factory = aiosqlite.Row
        await self._conn.executescript(SCHEMA_SQL)
        # Recover any interrupted runs cleanly
        now = time.time()
        await self._conn.execute(
            """
            UPDATE mirrored_releases
            SET status = 'failed', error_message = 'Interrupted by restart — click Re-mirror to retry', updated_at = ?
            WHERE status IN ('queued', 'downloading', 'verifying', 'uploading')
            """,
            (now,),
        )
        # Prune event log to keep DB compact
        await self._conn.execute(
            """
            DELETE FROM events WHERE id NOT IN (
                SELECT id FROM events ORDER BY id DESC LIMIT 500
            )
            """
        )
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        assert self._conn is not None, "Database not connected"
        return self._conn

    # ---------- Repos ----------

    async def create_repo(self, data: dict[str, Any]) -> dict[str, Any]:
        repo_id = uuid.uuid4().hex[:12]
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO repos (
                id, slug, enabled, watch_stable, watch_prereleases,
                include_globs, exclude_globs,
                target_channel_id, target_channel_title,
                prerelease_channel_id, prerelease_channel_title,
                topic_id, verify_sha256, post_notes,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                repo_id,
                data["slug"].strip(),
                1 if data.get("enabled", True) else 0,
                1 if data.get("watch_stable", True) else 0,
                1 if data.get("watch_prereleases", True) else 0,
                data.get("include_globs", "").strip(),
                data.get("exclude_globs", "").strip(),
                data.get("target_channel_id", "").strip(),
                data.get("target_channel_title", "").strip(),
                data.get("prerelease_channel_id", "").strip(),
                data.get("prerelease_channel_title", "").strip(),
                data.get("topic_id"),
                1 if data.get("verify_sha256", True) else 0,
                1 if data.get("post_notes", True) else 0,
                now,
                now,
            ),
        )
        await self.conn.commit()
        repo = await self.get_repo(repo_id)
        assert repo is not None
        return repo

    async def get_repo(self, repo_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM repos WHERE id = ?", (repo_id,))
        row = await cur.fetchone()
        return _decode_repo(row) if row else None

    async def get_repo_by_slug(self, slug: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM repos WHERE slug = ? COLLATE NOCASE", (slug.strip(),))
        row = await cur.fetchone()
        return _decode_repo(row) if row else None

    async def list_repos(self) -> list[dict[str, Any]]:
        cur = await self.conn.execute("SELECT * FROM repos ORDER BY created_at ASC")
        rows = await cur.fetchall()
        repos = []
        for r in rows:
            repo = _decode_repo(r)
            scur = await self.conn.execute(
                """
                SELECT
                    SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS mirrored_count
                FROM mirrored_releases WHERE repo_id = ?
                """,
                (repo["id"],),
            )
            stats = dict(await scur.fetchone())
            repo["mirrored_count"] = stats["mirrored_count"] or 0
            # Fetch genuinely most recent mirrored tag by completed_at
            tcur = await self.conn.execute(
                """
                SELECT tag_name, is_prerelease, completed_at
                FROM mirrored_releases
                WHERE repo_id = ? AND status = 'completed'
                ORDER BY COALESCE(completed_at, created_at) DESC LIMIT 1
                """,
                (repo["id"],),
            )
            trow = await tcur.fetchone()
            repo["last_mirrored_tag"] = trow["tag_name"] if trow else ""
            repos.append(repo)
        return repos

    async def update_repo(self, repo_id: str, **fields: Any) -> dict[str, Any] | None:
        if not fields:
            return await self.get_repo(repo_id)
        cleaned: dict[str, Any] = {}
        for k, v in fields.items():
            if k in ("enabled", "watch_stable", "watch_prereleases", "verify_sha256", "post_notes") and isinstance(v, bool):
                cleaned[k] = 1 if v else 0
            else:
                cleaned[k] = v
        cleaned["updated_at"] = time.time()
        cols = ", ".join(f"{k} = ?" for k in cleaned)
        vals = list(cleaned.values()) + [repo_id]
        await self.conn.execute(f"UPDATE repos SET {cols} WHERE id = ?", vals)
        await self.conn.commit()
        return await self.get_repo(repo_id)

    async def delete_repo(self, repo_id: str) -> None:
        await self.conn.execute("DELETE FROM repos WHERE id = ?", (repo_id,))
        await self.conn.commit()

    # ---------- Mirrored Releases ----------

    async def has_seen_release(self, repo_id: str, github_release_id: int) -> bool:
        cur = await self.conn.execute(
            """
            SELECT 1 FROM mirrored_releases
            WHERE repo_id = ? AND github_release_id = ? AND status NOT IN ('failed', 'dry_run')
            LIMIT 1
            """,
            (repo_id, github_release_id),
        )
        return (await cur.fetchone()) is not None

    async def count_failed_attempts(self, repo_id: str, github_release_id: int) -> int:
        """Real (non-dry-run) mirror attempts of this release that ended in failure."""
        cur = await self.conn.execute(
            """
            SELECT COUNT(*) FROM mirrored_releases
            WHERE repo_id = ? AND github_release_id = ? AND status = 'failed' AND dry_run = 0
            """,
            (repo_id, github_release_id),
        )
        row = await cur.fetchone()
        return int(row[0]) if row else 0

    async def get_resume_source(
        self,
        repo_id: str,
        github_release_id: int,
        target_channel_id: str,
        before_run_id: int,
    ) -> dict[str, Any] | None:
        """
        The latest earlier real attempt of this release to the same channel, if it failed.
        Its header and already-posted assets can be reused instead of posted again.
        """
        cur = await self.conn.execute(
            """
            SELECT * FROM mirrored_releases
            WHERE repo_id = ? AND github_release_id = ? AND target_channel_id = ?
              AND dry_run = 0 AND status != 'seen' AND id < ?
            ORDER BY id DESC LIMIT 1
            """,
            (repo_id, github_release_id, str(target_channel_id), before_run_id),
        )
        row = await cur.fetchone()
        if not row or row["status"] != "failed":
            return None
        return _decode_release(row)

    async def seen_release_map(self, repo_id: str) -> dict[int, dict[str, Any]]:
        cur = await self.conn.execute(
            """
            SELECT github_release_id, status, header_msg_id, dry_run, completed_at
            FROM mirrored_releases
            WHERE repo_id = ?
            ORDER BY id ASC
            """,
            (repo_id,),
        )
        rows = await cur.fetchall()
        out: dict[int, dict[str, Any]] = {}
        for r in rows:
            out[int(r["github_release_id"])] = dict(r)
        return out

    async def record_seen_release(
        self,
        repo_id: str,
        repo_slug: str,
        github_release_id: int,
        tag_name: str,
        release_name: str,
        is_prerelease: bool,
        published_at: str,
    ) -> None:
        if await self.has_seen_release(repo_id, github_release_id):
            return
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO mirrored_releases (
                repo_id, repo_slug, github_release_id, tag_name, release_name,
                is_prerelease, status, published_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'seen', ?, ?, ?)
            """,
            (
                repo_id,
                repo_slug,
                github_release_id,
                tag_name,
                release_name,
                1 if is_prerelease else 0,
                published_at,
                now,
                now,
            ),
        )
        await self.conn.commit()

    async def create_mirror_run(self, data: dict[str, Any]) -> dict[str, Any]:
        now = time.time()
        cur = await self.conn.execute(
            """
            INSERT INTO mirrored_releases (
                repo_id, repo_slug, github_release_id, tag_name, release_name,
                is_prerelease, status, target_channel_id, target_channel_title,
                assets_json, total_bytes, transferred_bytes, dry_run,
                published_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
            """,
            (
                data["repo_id"],
                data["repo_slug"],
                int(data["github_release_id"]),
                data["tag_name"],
                data.get("release_name", ""),
                1 if data.get("is_prerelease") else 0,
                data.get("status", "queued"),
                str(data.get("target_channel_id", "")),
                data.get("target_channel_title", ""),
                json.dumps(data.get("assets", [])),
                int(data.get("total_bytes", 0)),
                1 if data.get("dry_run") else 0,
                data.get("published_at", ""),
                now,
                now,
            ),
        )
        await self.conn.commit()
        run = await self.get_mirror_run(int(cur.lastrowid))
        assert run is not None
        return run

    async def get_mirror_run(self, run_id: int) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM mirrored_releases WHERE id = ?", (run_id,))
        row = await cur.fetchone()
        return _decode_release(row) if row else None

    async def update_mirror_run(self, run_id: int, **fields: Any) -> None:
        if not fields:
            return
        if "assets" in fields:
            fields["assets_json"] = json.dumps(fields.pop("assets"))
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{k} = ?" for k in fields)
        vals = list(fields.values()) + [run_id]
        await self.conn.execute(f"UPDATE mirrored_releases SET {cols} WHERE id = ?", vals)
        await self.conn.commit()

    async def list_mirror_runs(self, limit: int = 80, include_seen: bool = False) -> list[dict[str, Any]]:
        if include_seen:
            cur = await self.conn.execute(
                "SELECT * FROM mirrored_releases ORDER BY id DESC LIMIT ?",
                (limit,),
            )
        else:
            cur = await self.conn.execute(
                "SELECT * FROM mirrored_releases WHERE status != 'seen' ORDER BY id DESC LIMIT ?",
                (limit,),
            )
        rows = await cur.fetchall()
        return [_decode_release(r) for r in rows]

    # ---------- Events ----------

    async def log_event(self, level: str, message: str, repo_slug: str | None = None) -> dict[str, Any]:
        now = time.time()
        cur = await self.conn.execute(
            "INSERT INTO events (repo_slug, level, message, created_at) VALUES (?, ?, ?, ?)",
            (repo_slug, level, message, now),
        )
        await self.conn.commit()
        return {
            "id": cur.lastrowid,
            "repo_slug": repo_slug,
            "level": level,
            "message": message,
            "created_at": now,
        }

    async def list_events(self, limit: int = 120) -> list[dict[str, Any]]:
        cur = await self.conn.execute("SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,))
        rows = await cur.fetchall()
        return [dict(r) for r in reversed(rows)]
