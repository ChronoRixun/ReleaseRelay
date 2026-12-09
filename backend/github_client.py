from __future__ import annotations

import asyncio
import fnmatch
import hashlib
import re
import time
from pathlib import Path
from typing import Any, Awaitable, Callable

import httpx

from .config import load_config

_REPO_URL_RE = re.compile(r"(?:https?://)?(?:www\.)?github\.com/([^/\s]+)/([^/\s#?]+)", re.IGNORECASE)
_SLUG_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_SHA256_LINE_RE = re.compile(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$")


def normalize_slug(raw: str) -> str:
    s = raw.strip().rstrip("/")
    if s.endswith(".git"):
        s = s[:-4]
    m = _REPO_URL_RE.match(s)
    if m:
        s = f"{m.group(1)}/{m.group(2)}"
    if not _SLUG_RE.match(s):
        raise ValueError(f"Invalid GitHub repo '{raw}'. Expected 'owner/repo' or a GitHub repo URL.")
    return s


def human_bytes(num: int | float) -> str:
    n = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024.0 or unit == "TiB":
            return f"{int(n)} B" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024.0
    return f"{n:.2f} TiB"


def parse_globs(raw: str) -> list[str]:
    if not raw or not raw.strip():
        return []
    tokens = re.split(r"[,;\n]+", raw)
    return [t.strip() for t in tokens if t.strip()]


def match_asset_filters(
    assets: list[dict[str, Any]],
    include_globs: str = "",
    exclude_globs: str = "",
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """
    Filter release assets using case-insensitive fnmatch include/exclude patterns.
    Empty include_globs means include all assets by default, then apply exclude_globs.
    Returns (matched_assets, annotated_all_assets).
    """
    includes = parse_globs(include_globs)
    excludes = parse_globs(exclude_globs)

    matched: list[dict[str, Any]] = []
    annotated: list[dict[str, Any]] = []

    for asset in assets:
        name = str(asset.get("name", ""))
        low = name.lower()

        inc_ok = True if not includes else any(fnmatch.fnmatchcase(low, pat.lower()) for pat in includes)
        exc_hit = any(fnmatch.fnmatchcase(low, pat.lower()) for pat in excludes) if excludes else False

        is_match = inc_ok and not exc_hit
        reason = "matched"
        if not inc_ok:
            reason = "no include match"
        elif exc_hit:
            reason = "excluded"

        entry = {
            "id": asset.get("id"),
            "name": name,
            "size": int(asset.get("size", 0)),
            "size_human": human_bytes(asset.get("size", 0)),
            "browser_download_url": asset.get("browser_download_url", ""),
            "api_url": asset.get("url", ""),
            "content_type": asset.get("content_type", ""),
            "matched": is_match,
            "reason": reason,
        }
        annotated.append(entry)
        if is_match:
            matched.append(entry)

    return matched, annotated


def parse_sha256sums(text: str) -> dict[str, str]:
    """Parse standard sha256sum output into {filename_lower: hex_digest}."""
    out: dict[str, str] = {}
    for line in text.splitlines():
        m = _SHA256_LINE_RE.match(line)
        if m:
            digest = m.group(1).lower()
            fname = Path(m.group(2).strip()).name
            out[fname.lower()] = digest
    return out


def _sha256_file_sync(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while chunk := fh.read(4 * 1024 * 1024):
            h.update(chunk)
    return h.hexdigest().lower()


async def compute_file_sha256(path: Path) -> str:
    return await asyncio.to_thread(_sha256_file_sync, path)


class GitHubClient:
    """Async GitHub Releases client with ETag caching, rate-limit tracking, and streaming downloads."""

    API_BASE = "https://api.github.com"

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None
        self.rate_limit: dict[str, Any] = {
            "limit": None,
            "remaining": None,
            "reset_at": None,
            "authenticated": False,
        }

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=15.0, read=60.0, write=30.0, pool=15.0),
            follow_redirects=True,
        )

    async def close(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    def _headers(self, etag: str | None = None, accept: str = "application/vnd.github+json") -> dict[str, str]:
        cfg = load_config()
        token = str(cfg.get("github_token") or "").strip()
        h = {
            "Accept": accept,
            "User-Agent": "ReleaseRelay/1.0",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if token:
            h["Authorization"] = f"Bearer {token}"
        if etag:
            h["If-None-Match"] = etag
        return h

    def _update_rate_limit(self, headers: httpx.Headers) -> None:
        cfg = load_config()
        self.rate_limit["authenticated"] = bool(str(cfg.get("github_token") or "").strip())
        if "x-ratelimit-limit" in headers:
            try:
                self.rate_limit["limit"] = int(headers["x-ratelimit-limit"])
                self.rate_limit["remaining"] = int(headers["x-ratelimit-remaining"])
                self.rate_limit["reset_at"] = int(headers["x-ratelimit-reset"])
            except (ValueError, KeyError):
                pass

    @property
    def client(self) -> httpx.AsyncClient:
        assert self._client is not None, "GitHubClient not started"
        return self._client

    async def get_repo_info(self, slug: str) -> dict[str, Any]:
        clean = normalize_slug(slug)
        resp = await self.client.get(f"{self.API_BASE}/repos/{clean}", headers=self._headers())
        self._update_rate_limit(resp.headers)
        if resp.status_code == 404:
            raise ValueError(f"Repository '{clean}' not found (if private, add a GitHub PAT in Settings).")
        if resp.status_code == 403 and resp.headers.get("x-ratelimit-remaining") == "0":
            raise RuntimeError("GitHub API rate limit exceeded. Add a GitHub token in Settings for 5,000 req/hr.")
        resp.raise_for_status()
        data = resp.json()
        return {
            "slug": data.get("full_name", clean),
            "description": data.get("description") or "",
            "private": bool(data.get("private", False)),
            "html_url": data.get("html_url", f"https://github.com/{clean}"),
        }

    async def fetch_releases(
        self,
        slug: str,
        per_page: int = 20,
        etag: str | None = None,
    ) -> tuple[bool, str, list[dict[str, Any]]]:
        """
        Fetch releases for a repo.
        Returns (not_modified, new_etag, releases_list).
        When ETag matches, GitHub returns 304 and costs 0 rate-limit points.
        """
        clean = normalize_slug(slug)
        resp = await self.client.get(
            f"{self.API_BASE}/repos/{clean}/releases",
            params={"per_page": per_page},
            headers=self._headers(etag=etag),
        )
        self._update_rate_limit(resp.headers)
        if resp.status_code == 304:
            return True, etag or "", []
        if resp.status_code == 404:
            raise ValueError(f"Repository '{clean}' not found or inaccessible.")
        if resp.status_code == 403 and resp.headers.get("x-ratelimit-remaining") == "0":
            raise RuntimeError("GitHub API rate limit exceeded. Add a GitHub PAT in Settings.")
        resp.raise_for_status()
        new_etag = resp.headers.get("etag") or ""
        return False, new_etag, resp.json()

    async def fetch_release_by_id(self, slug: str, release_id: int) -> dict[str, Any]:
        clean = normalize_slug(slug)
        resp = await self.client.get(
            f"{self.API_BASE}/repos/{clean}/releases/{release_id}",
            headers=self._headers(),
        )
        self._update_rate_limit(resp.headers)
        resp.raise_for_status()
        return resp.json()

    async def fetch_text_asset(self, asset: dict[str, Any]) -> str:
        cfg = load_config()
        has_token = bool(str(cfg.get("github_token") or "").strip())
        if has_token and asset.get("api_url"):
            url = asset["api_url"]
            headers = self._headers(accept="application/octet-stream")
        else:
            url = asset["browser_download_url"]
            headers = {"User-Agent": "ReleaseRelay/1.0"}
        resp = await self.client.get(url, headers=headers)
        resp.raise_for_status()
        return resp.text

    async def download_asset(
        self,
        asset: dict[str, Any],
        dest_path: Path,
        on_chunk: Callable[[int], Awaitable[None]] | None = None,
        cancel_event: asyncio.Event | None = None,
    ) -> Path:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        cfg = load_config()
        has_token = bool(str(cfg.get("github_token") or "").strip())
        if has_token and asset.get("api_url"):
            url = asset["api_url"]
            headers = self._headers(accept="application/octet-stream")
        else:
            url = asset["browser_download_url"]
            headers = {"User-Agent": "ReleaseRelay/1.0"}

        tmp_path = dest_path.with_suffix(dest_path.suffix + ".part")
        try:
            async with self.client.stream("GET", url, headers=headers) as resp:
                resp.raise_for_status()
                with open(tmp_path, "wb") as fh:
                    async for chunk in resp.aiter_bytes(chunk_size=512 * 1024):
                        if cancel_event and cancel_event.is_set():
                            raise asyncio.CancelledError("Download cancelled")
                        fh.write(chunk)
                        if on_chunk:
                            await on_chunk(len(chunk))
            tmp_path.replace(dest_path)
            return dest_path
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise
