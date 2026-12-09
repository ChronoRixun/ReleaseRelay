from __future__ import annotations

import asyncio
import html
import re
import shutil
import time
from collections import deque
from pathlib import Path
from typing import Any

from .config import DOWNLOAD_DIR, load_config
from .db import Database
from .github_client import (
    GitHubClient,
    compute_file_sha256,
    human_bytes,
    match_asset_filters,
    normalize_slug,
    parse_sha256sums,
)
from .models import CreateRepoRequest, MirrorReleaseRequest, UpdateRepoRequest
from .mtproto import TelegramRelay

# The watcher stops retrying a release on its own after this many failed attempts.
MAX_AUTO_ATTEMPTS = 3
# Without a GitHub token, polling uses at most this many of the 60 anonymous requests/hour.
ANON_POLLS_PER_HOUR = 30


class SpeedMeter:
    def __init__(self, window_s: float = 3.0) -> None:
        self.window_s = window_s
        self._samples: deque[tuple[float, int]] = deque()

    def record(self, nbytes: int) -> None:
        now = time.monotonic()
        self._samples.append((now, nbytes))
        self._prune(now)

    def _prune(self, now: float) -> None:
        cutoff = now - self.window_s
        while self._samples and self._samples[0][0] < cutoff:
            self._samples.popleft()

    def mbps(self) -> float:
        now = time.monotonic()
        self._prune(now)
        if not self._samples:
            return 0.0
        total = sum(b for _, b in self._samples)
        span = max(0.5, now - self._samples[0][0])
        return round((total / span) / (1024 * 1024), 2)


_MD_LINK_RE = re.compile(r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)")
_MD_BOLD_RE = re.compile(r"\*\*(.+?)\*\*")
_MD_HEADING_RE = re.compile(r"^\s{0,3}#{1,6}\s+(.*?)\s*#*\s*$")
_MD_BULLET_RE = re.compile(r"^(\s*)[-*+]\s+(.*)$")
_TG_MESSAGE_LIMIT = 4096


def _md_inline_to_tg_html(text: str) -> str:
    """Escape one line and convert inline code, links and bold. Every tag opened is closed."""
    out = []
    # Odd-numbered parts are `code spans`
    for i, part in enumerate(re.split(r"`([^`\n]+)`", text)):
        if i % 2:
            out.append(f"<code>{html.escape(part)}</code>")
            continue
        s = html.escape(part, quote=False)
        # The URL is already &-escaped by the line above; only quotes still need escaping
        s = _MD_LINK_RE.sub(
            lambda m: f'<a href="{m.group(2).replace(chr(34), "&quot;")}">{m.group(1)}</a>', s
        )
        s = _MD_BOLD_RE.sub(lambda m: f"<b>{m.group(1)}</b>", s)
        out.append(s)
    return "".join(out)


def markdown_to_telegram_html(md: str) -> str:
    """
    Convert GitHub release-note Markdown into the HTML subset Telegram accepts.
    Tags are opened and closed within each line, so truncating by lines stays valid.
    """
    lines_out: list[str] = []
    in_fence = False
    for line in md.replace("\r\n", "\n").split("\n"):
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            lines_out.append(f"<code>{html.escape(line)}</code>" if line.strip() else "")
            continue
        m = _MD_HEADING_RE.match(line)
        if m:
            lines_out.append(f"<b>{_md_inline_to_tg_html(m.group(1))}</b>")
            continue
        m = _MD_BULLET_RE.match(line)
        if m:
            indent = "    " * (len(m.group(1).expandtabs(4)) // 2)
            lines_out.append(f"{indent}• {_md_inline_to_tg_html(m.group(2))}")
            continue
        lines_out.append(_md_inline_to_tg_html(line))
    return "\n".join(lines_out)


def _truncate_md(md: str, limit: int) -> str:
    if len(md) <= limit:
        return md
    cut = md[:limit]
    nl = cut.rfind("\n")
    if nl > limit // 2:
        cut = cut[:nl]
    return cut.rstrip() + "\n… (truncated)"


def format_release_header_html(
    repo_slug: str,
    release: dict[str, Any],
    matched_assets: list[dict[str, Any]],
    max_notes_chars: int = 2800,
) -> str:
    """Build a self-contained Telegram HTML announcement (readable without GitHub access)."""
    tag = html.escape(str(release.get("tag_name") or ""))
    title = html.escape(str(release.get("name") or release.get("tag_name") or ""))
    is_pre = bool(release.get("prerelease"))
    badge = "PRE-RELEASE · BETA" if is_pre else "STABLE RELEASE"

    head = [
        f"<b>[{badge}]</b>  <code>{html.escape(repo_slug)}</code>",
        f"<b>{title}</b>  (<code>{tag}</code>)",
    ]
    tail: list[str] = []
    if matched_assets:
        total = sum(int(a.get("size", 0)) for a in matched_assets)
        tail.append("")
        tail.append(f"<b>Attached Packages ({len(matched_assets)} · {human_bytes(total)}):</b>")
        for a in matched_assets:
            tail.append(f"• <code>{html.escape(a['name'])}</code> ({human_bytes(a['size'])})")

    body_raw = (release.get("body") or "").strip()
    budget = max_notes_chars
    while True:
        notes = ["", markdown_to_telegram_html(_truncate_md(body_raw, budget))] if body_raw else []
        out = "\n".join(head + notes + tail)
        # Telegram counts text after parsing tags, so measuring the HTML is a safe upper bound.
        # Shrink the notes instead of slicing the HTML, which could cut a tag in half.
        if len(out) <= _TG_MESSAGE_LIMIT or not body_raw or budget <= 100:
            return out
        budget = max(100, budget - (len(out) - _TG_MESSAGE_LIMIT) - 50)


class ReleasePipeline:
    """Watches configured GitHub repos and mirrors matching releases + assets to Telegram."""

    def __init__(self, db: Database, gh: GitHubClient, tg: TelegramRelay) -> None:
        self.db = db
        self.gh = gh
        self.tg = tg
        self._ws_clients: set[Any] = set()
        self._queue: asyncio.Queue[tuple[int, dict[str, Any], dict[str, Any], bool]] = asyncio.Queue()
        self._poller_task: asyncio.Task[None] | None = None
        self._worker_task: asyncio.Task[None] | None = None
        self._telemetry_task: asyncio.Task[None] | None = None
        self._poll_wake = asyncio.Event()
        self._cancel_active = asyncio.Event()
        self._next_poll_at: float | None = None
        self._polling_now: bool = False
        self._active_run: dict[str, Any] | None = None
        self._active_stage: str = ""
        self._active_asset_name: str = ""
        self._dl_meter = SpeedMeter()
        self._ul_meter = SpeedMeter()
        self._rate_floor_warned = False

    async def start(self) -> None:
        self._poller_task = asyncio.create_task(self._poller_loop())
        self._worker_task = asyncio.create_task(self._mirror_worker_loop())
        self._telemetry_task = asyncio.create_task(self._telemetry_loop())

    async def stop(self) -> None:
        self._cancel_active.set()
        for t in (self._poller_task, self._worker_task, self._telemetry_task):
            if t and not t.done():
                t.cancel()

    def register_ws(self, ws: Any) -> None:
        self._ws_clients.add(ws)

    def unregister_ws(self, ws: Any) -> None:
        self._ws_clients.discard(ws)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        if not self._ws_clients:
            return
        dead = []
        for ws in list(self._ws_clients):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._ws_clients.discard(ws)

    async def emit_event(self, level: str, message: str, repo_slug: str | None = None) -> None:
        ev = await self.db.log_event(level, message, repo_slug=repo_slug)
        await self.broadcast({"type": "event", "event": ev})

    def wake_poller(self) -> None:
        self._poll_wake.set()

    # ---------- Repo Management ----------

    async def add_repo(self, req: CreateRepoRequest) -> dict[str, Any]:
        slug = normalize_slug(req.slug)
        if await self.db.get_repo_by_slug(slug):
            raise ValueError(f"Repository '{slug}' is already watched.")

        # Validate repo exists & fetch current releases
        info = await self.gh.get_repo_info(slug)
        canonical_slug = info["slug"]
        _, etag, releases = await self.gh.fetch_releases(canonical_slug, per_page=20)
        non_draft = [r for r in releases if not r.get("draft")]

        repo = await self.db.create_repo(
            {
                **req.model_dump(),
                "slug": canonical_slug,
            }
        )
        latest_tag = non_draft[0]["tag_name"] if non_draft else ""
        await self.db.update_repo(
            repo["id"],
            etag=etag,
            last_checked_at=time.time(),
            latest_seen_tag=latest_tag,
        )

        # Seed existing releases so adding a repo never spams historical releases
        eligible = [
            r
            for r in non_draft
            if (r.get("prerelease") and repo["watch_prereleases"])
            or (not r.get("prerelease") and repo["watch_stable"])
        ]

        to_seed = non_draft
        mirror_target = None
        if req.initial_action == "mirror_latest" and eligible:
            mirror_target = eligible[0]
            to_seed = [r for r in non_draft if r["id"] != mirror_target["id"]]

        for r in to_seed:
            await self.db.record_seen_release(
                repo_id=repo["id"],
                repo_slug=canonical_slug,
                github_release_id=int(r["id"]),
                tag_name=r.get("tag_name", ""),
                release_name=r.get("name") or r.get("tag_name", ""),
                is_prerelease=bool(r.get("prerelease")),
                published_at=r.get("published_at") or "",
            )

        await self.emit_event(
            "info",
            f"Added watched repo {canonical_slug} (seeded {len(to_seed)} existing release(s))",
            repo_slug=canonical_slug,
        )

        if mirror_target is not None:
            await self.enqueue_release_mirror(repo, mirror_target, dry_run=False)

        await self._push_snapshot()
        refreshed = await self.db.get_repo(repo["id"])
        assert refreshed is not None
        return refreshed

    async def update_repo(self, repo_id: str, req: UpdateRepoRequest) -> dict[str, Any]:
        # topic_id may be explicitly set to null to clear it; other nulls mean "unchanged"
        updates = {
            k: v
            for k, v in req.model_dump(exclude_unset=True).items()
            if v is not None or k == "topic_id"
        }
        repo = await self.db.update_repo(repo_id, **updates)
        if not repo:
            raise ValueError("Repository not found")
        await self.emit_event("info", f"Updated settings for {repo['slug']}", repo_slug=repo["slug"])
        await self._push_snapshot()
        return repo

    async def delete_repo(self, repo_id: str) -> None:
        repo = await self.db.get_repo(repo_id)
        if repo:
            await self.db.delete_repo(repo_id)
            await self.emit_event("warn", f"Removed watched repo {repo['slug']}", repo_slug=repo["slug"])
            await self._push_snapshot()

    async def list_repo_releases_live(self, repo_id: str) -> dict[str, Any]:
        """Fetch live GitHub releases for a watched repo and annotate with glob matches & mirror status."""
        repo = await self.db.get_repo(repo_id)
        if not repo:
            raise ValueError("Repository not found")
        _, etag, releases = await self.gh.fetch_releases(repo["slug"], per_page=20)
        if etag:
            await self.db.update_repo(repo_id, etag=etag, last_checked_at=time.time(), last_error=None)

        seen_map = await self.db.seen_release_map(repo_id)
        items = []
        for rel in releases:
            if rel.get("draft"):
                continue
            matched, all_assets = match_asset_filters(
                rel.get("assets") or [],
                repo["include_globs"],
                repo["exclude_globs"],
            )
            seen = seen_map.get(int(rel["id"]))
            items.append(
                {
                    "github_release_id": int(rel["id"]),
                    "tag_name": rel.get("tag_name", ""),
                    "name": rel.get("name") or rel.get("tag_name", ""),
                    "is_prerelease": bool(rel.get("prerelease")),
                    "published_at": rel.get("published_at") or "",
                    "body_preview": (rel.get("body") or "")[:360],
                    "matched_count": len(matched),
                    "matched_bytes": sum(a["size"] for a in matched),
                    "matched_human": human_bytes(sum(a["size"] for a in matched)),
                    "total_assets": len(all_assets),
                    "assets": all_assets,
                    "mirror_status": seen["status"] if seen else "unseen",
                    "header_msg_id": seen.get("header_msg_id") if seen else None,
                }
            )
        return {"repo": repo, "releases": items}

    async def trigger_manual_mirror(self, repo_id: str, req: MirrorReleaseRequest) -> dict[str, Any]:
        repo = await self.db.get_repo(repo_id)
        if not repo:
            raise ValueError("Repository not found")
        rel = await self.gh.fetch_release_by_id(repo["slug"], req.github_release_id)
        return await self.enqueue_release_mirror(repo, rel, dry_run=req.dry_run)

    # ---------- Polling ----------

    async def poll_all_now(self) -> dict[str, Any]:
        if self._polling_now:
            return {"status": "already_polling"}
        self._polling_now = True
        checked = 0
        queued = 0
        try:
            repos = await self.db.list_repos()
            for repo in repos:
                if not repo["enabled"]:
                    continue
                checked += 1
                queued += await self._poll_single_repo(repo)
            await self._push_snapshot()
            return {"checked": checked, "queued": queued}
        finally:
            self._polling_now = False

    async def poll_single_repo_by_id(self, repo_id: str) -> dict[str, Any]:
        repo = await self.db.get_repo(repo_id)
        if not repo:
            raise ValueError("Repository not found")
        queued = await self._poll_single_repo(repo, ignore_etag=True)
        await self._push_snapshot()
        return {"slug": repo["slug"], "queued": queued}

    async def _poll_single_repo(self, repo: dict[str, Any], ignore_etag: bool = False) -> int:
        try:
            etag = None if ignore_etag else (repo.get("etag") or None)
            not_mod, new_etag, releases = await self.gh.fetch_releases(repo["slug"], per_page=15, etag=etag)
            if not_mod:
                await self.db.update_repo(repo["id"], last_checked_at=time.time(), last_error=None)
                return 0

            non_draft = [r for r in releases if not r.get("draft")]
            if non_draft:
                await self.db.update_repo(repo["id"], latest_seen_tag=non_draft[0].get("tag_name", ""))

            # Process oldest-to-newest so multiple releases arrive chronologically in Telegram
            new_to_mirror = []
            for rel in reversed(non_draft):
                rel_id = int(rel["id"])
                if await self.db.has_seen_release(repo["id"], rel_id):
                    continue
                if await self.db.count_failed_attempts(repo["id"], rel_id) >= MAX_AUTO_ATTEMPTS:
                    # Gave up already; only a manual Re-mirror / Mirror Now will try again
                    continue
                is_pre = bool(rel.get("prerelease"))
                if is_pre and not repo["watch_prereleases"]:
                    await self.db.record_seen_release(
                        repo["id"], repo["slug"], rel_id, rel.get("tag_name", ""),
                        rel.get("name") or "", True, rel.get("published_at") or "",
                    )
                    continue
                if (not is_pre) and not repo["watch_stable"]:
                    await self.db.record_seen_release(
                        repo["id"], repo["slug"], rel_id, rel.get("tag_name", ""),
                        rel.get("name") or "", False, rel.get("published_at") or "",
                    )
                    continue
                new_to_mirror.append(rel)

            if new_to_mirror and not self.tg.status()["authorized"]:
                # Don't burn retry attempts (or store the ETag) while Telegram isn't connected:
                # the next poll after signing in will pick these releases up again.
                msg = f"Telegram not signed in: {len(new_to_mirror)} new release(s) waiting"
                await self.db.update_repo(repo["id"], last_checked_at=time.time(), last_error=msg)
                await self.emit_event("warn", f"{repo['slug']}: {msg}", repo_slug=repo["slug"])
                return 0

            # Store the ETag only when nothing was queued. If something was queued, the next
            # poll does a full fetch so a failed run gets retried even when GitHub reports
            # "not modified".
            await self.db.update_repo(
                repo["id"],
                etag="" if new_to_mirror else (new_etag or repo.get("etag") or ""),
                last_checked_at=time.time(),
                last_error=None,
            )

            for rel in new_to_mirror:
                await self.enqueue_release_mirror(repo, rel, dry_run=False)

            return len(new_to_mirror)
        except Exception as exc:
            await self.db.update_repo(repo["id"], last_checked_at=time.time(), last_error=str(exc))
            await self.emit_event("error", f"Poll failed for {repo['slug']}: {exc}", repo_slug=repo["slug"])
            return 0

    async def _effective_poll_interval(self, cfg: dict[str, Any]) -> int:
        """
        The configured interval, raised if needed so polling without a GitHub token stays
        within half of GitHub's anonymous limit (60 requests/hour, and every poll costs one
        even when nothing changed).
        """
        interval = max(30, int(cfg.get("poll_interval_seconds", 300)))
        if str(cfg.get("github_token") or "").strip():
            self._rate_floor_warned = False
            return interval
        enabled = sum(1 for r in await self.db.list_repos() if r["enabled"])
        floor = enabled * 3600 // ANON_POLLS_PER_HOUR
        if interval >= floor:
            return interval
        if not self._rate_floor_warned:
            self._rate_floor_warned = True
            await self.emit_event(
                "warn",
                f"No GitHub token: polling every {floor // 60} min instead of {interval}s "
                f"to stay under GitHub's 60 requests/hour limit for {enabled} repo(s). "
                "Add a token in Settings to poll faster.",
            )
        return floor

    async def _poller_loop(self) -> None:
        while True:
            try:
                cfg = load_config()
                if not cfg.get("poll_enabled"):
                    self._next_poll_at = None
                    self._poll_wake.clear()
                    await self._poll_wake.wait()
                    continue

                interval = await self._effective_poll_interval(cfg)
                self._next_poll_at = time.time() + interval
                self._poll_wake.clear()
                try:
                    await asyncio.wait_for(self._poll_wake.wait(), timeout=interval)
                except asyncio.TimeoutError:
                    pass

                cfg = load_config()
                if cfg.get("poll_enabled"):
                    await self.poll_all_now()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                await self.emit_event("error", f"Poller loop error: {exc}")
                await asyncio.sleep(10)

    # ---------- Mirror Queue & Worker ----------

    def _resolve_channel_config(self, repo: dict[str, Any], is_prerelease: bool) -> tuple[str, str]:
        cfg = load_config()
        if is_prerelease and repo.get("prerelease_channel_id"):
            return repo["prerelease_channel_id"], repo.get("prerelease_channel_title") or repo["prerelease_channel_id"]
        if repo.get("target_channel_id"):
            return repo["target_channel_id"], repo.get("target_channel_title") or repo["target_channel_id"]
        return cfg.get("default_channel_id") or "me", cfg.get("default_channel_title") or cfg.get("default_channel_id") or "Saved Messages"

    async def enqueue_release_mirror(
        self,
        repo: dict[str, Any],
        release: dict[str, Any],
        dry_run: bool = False,
    ) -> dict[str, Any]:
        matched, _ = match_asset_filters(
            release.get("assets") or [],
            repo.get("include_globs", ""),
            repo.get("exclude_globs", ""),
        )
        is_pre = bool(release.get("prerelease"))
        ch_id, ch_title = self._resolve_channel_config(repo, is_pre)
        total_bytes = sum(int(a["size"]) for a in matched)

        assets_state = [
            {
                "name": a["name"],
                "size": a["size"],
                "size_human": a["size_human"],
                "status": "queued",
                "tg_message_id": None,
                "sha256": None,
                "verified": None,
                "error": None,
            }
            for a in matched
        ]

        run = await self.db.create_mirror_run(
            {
                "repo_id": repo["id"],
                "repo_slug": repo["slug"],
                "github_release_id": int(release["id"]),
                "tag_name": release.get("tag_name", ""),
                "release_name": release.get("name") or release.get("tag_name", ""),
                "is_prerelease": is_pre,
                "status": "queued",
                "target_channel_id": ch_id,
                "target_channel_title": ch_title,
                "assets": assets_state,
                "total_bytes": total_bytes,
                "dry_run": dry_run,
                "published_at": release.get("published_at") or "",
            }
        )

        tag_label = "[DRY RUN] " if dry_run else ""
        kind = "BETA" if is_pre else "STABLE"
        await self.emit_event(
            "info",
            f"{tag_label}Queued {repo['slug']} {release.get('tag_name')} [{kind}] "
            f"({len(matched)} asset(s), {human_bytes(total_bytes)}) -> {ch_title}",
            repo_slug=repo["slug"],
        )
        await self._queue.put((run["id"], repo, release, dry_run))
        await self._push_snapshot()
        return run

    async def _mirror_worker_loop(self) -> None:
        while True:
            try:
                run_id, repo, release, dry_run = await self._queue.get()
                try:
                    await self._execute_mirror_run(run_id, repo, release, dry_run)
                finally:
                    self._queue.task_done()
                    self._active_run = None
                    self._active_stage = ""
                    self._active_asset_name = ""
                    await self._push_snapshot()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                await self.emit_event("error", f"Mirror worker unexpected error: {exc}")

    async def _execute_mirror_run(
        self,
        run_id: int,
        repo: dict[str, Any],
        release: dict[str, Any],
        dry_run: bool,
    ) -> None:
        self._cancel_active.clear()
        run_dir = DOWNLOAD_DIR / f"run_{run_id}"
        cfg = load_config()

        try:
            run = await self.db.get_mirror_run(run_id)
            if not run:
                return
            self._active_run = run

            raw_assets = release.get("assets") or []
            matched, all_annotated = match_asset_filters(
                raw_assets,
                repo.get("include_globs", ""),
                repo.get("exclude_globs", ""),
            )
            assets_state = run["assets"]

            # Resolve Telegram target before downloading gigabytes (unless dry-run)
            target_entity: Any = None
            resumed_header_id: int | None = None
            if not dry_run:
                if not self.tg.status()["authorized"]:
                    raise RuntimeError("Telegram is not signed in. Configure Bot or User session in Settings first.")
                target_entity, resolved_title = await self.tg.resolve_target(run["target_channel_id"])
                if resolved_title and resolved_title != run["target_channel_title"]:
                    await self.db.update_mirror_run(run_id, target_channel_title=resolved_title)

                # Reject oversized files before downloading anything or posting the header
                limit = self.tg.max_file_bytes
                too_big = [a for a in matched if int(a["size"]) > limit]
                if too_big:
                    names = ", ".join(f"{a['name']} ({a['size_human']})" for a in too_big)
                    raise RuntimeError(
                        f"Too large for this Telegram account's {human_bytes(limit)} limit: {names}. "
                        "Exclude it with a glob or use a Premium user session."
                    )

                # Resume a previous failed attempt to the same channel instead of reposting
                prior = await self.db.get_resume_source(
                    repo["id"], int(release["id"]), run["target_channel_id"], run_id
                )
                if prior:
                    posted = {
                        a["name"]: a
                        for a in prior["assets"]
                        if a.get("status") == "posted" and a.get("tg_message_id")
                    }
                    for st in assets_state:
                        p = posted.get(st["name"])
                        if p:
                            st.update(
                                status="posted",
                                tg_message_id=p["tg_message_id"],
                                sha256=p.get("sha256"),
                                verified=p.get("verified"),
                            )
                    resumed_header_id = prior.get("header_msg_id")
                    already = sum(1 for st in assets_state if st["status"] == "posted")
                    if resumed_header_id or already:
                        await self.db.update_mirror_run(
                            run_id, assets=assets_state, header_msg_id=resumed_header_id
                        )
                        await self.emit_event(
                            "info",
                            f"Resuming {repo['slug']} {release.get('tag_name')}: "
                            f"{'header and ' if resumed_header_id else ''}{already} asset(s) already posted, not reposting",
                            repo_slug=repo["slug"],
                        )

            # Optional SHA256SUMS.txt lookup (even if SHA256SUMS.txt itself isn't in matched_assets!)
            expected_hashes: dict[str, str] = {}
            if repo.get("verify_sha256") and matched:
                sha_asset = next(
                    (a for a in all_annotated if "sha256" in a["name"].lower() and a["size"] < 512 * 1024),
                    None,
                )
                if sha_asset:
                    try:
                        txt = await self.gh.fetch_text_asset(sha_asset)
                        expected_hashes = parse_sha256sums(txt)
                    except Exception as exc:
                        await self.emit_event("warn", f"Could not read {sha_asset['name']}: {exc}", repo_slug=repo["slug"])

            # Step 1: Download & verify assets (skipping any a previous attempt already posted)
            downloaded_files: list[tuple[int, dict[str, Any], Path | None]] = []
            transferred_total = sum(
                int(st["size"]) for st in assets_state if st["status"] == "posted"
            )

            for idx, asset in enumerate(matched):
                if assets_state[idx]["status"] == "posted":
                    continue
                self._active_stage = "downloading"
                self._active_asset_name = asset["name"]
                assets_state[idx]["status"] = "downloading"
                await self.db.update_mirror_run(run_id, status="downloading", assets=assets_state)

                if dry_run:
                    # Simulate fast download progress
                    for _ in range(4):
                        await asyncio.sleep(0.12)
                        step_b = max(1, asset["size"] // 4)
                        self._dl_meter.record(step_b)
                    assets_state[idx]["verified"] = True if asset["name"].lower() in expected_hashes else None
                    downloaded_files.append((idx, asset, None))
                else:
                    dest = run_dir / asset["name"]

                    async def on_dl_chunk(n: int) -> None:
                        self._dl_meter.record(n)

                    await self.gh.download_asset(asset, dest, on_chunk=on_dl_chunk, cancel_event=self._cancel_active)

                    if repo.get("verify_sha256"):
                        self._active_stage = "verifying"
                        assets_state[idx]["status"] = "verifying"
                        await self.db.update_mirror_run(run_id, status="verifying", assets=assets_state)
                        digest = await compute_file_sha256(dest)
                        assets_state[idx]["sha256"] = digest
                        expected = expected_hashes.get(asset["name"].lower())
                        if expected:
                            if digest != expected:
                                raise RuntimeError(
                                    f"SHA-256 mismatch for {asset['name']}: got {digest[:16]}, expected {expected[:16]}"
                                )
                            assets_state[idx]["verified"] = True
                    downloaded_files.append((idx, asset, dest))

            # Step 2: Post formatted release announcement header
            header_msg_id: int | None = None
            header_html = format_release_header_html(
                repo["slug"],
                release,
                matched,
                max_notes_chars=int(cfg.get("max_notes_chars", 2800)),
            )

            async def on_flood(wait_s: int, is_prem: bool, is_new: bool) -> None:
                if is_new:
                    kind = "FLOOD_PREMIUM_WAIT" if is_prem else "FLOOD_WAIT"
                    await self.emit_event(
                        "flood",
                        f"Telegram {kind}: pausing workers for {wait_s}s",
                        repo_slug=repo["slug"],
                    )

            if repo.get("post_notes", True) and resumed_header_id:
                header_msg_id = resumed_header_id
            elif repo.get("post_notes", True):
                if dry_run:
                    await asyncio.sleep(0.15)
                    header_msg_id = 5000 + run_id
                else:
                    header_msg_id = await self.tg.send_html_message(
                        target_entity,
                        header_html,
                        topic_id=repo.get("topic_id"),
                        on_flood=on_flood,
                    )
                await self.db.update_mirror_run(run_id, header_msg_id=header_msg_id)
                await self.emit_event(
                    "info",
                    f"{'[DRY RUN] ' if dry_run else ''}Posted release header for {repo['slug']} {release.get('tag_name')} -> msg #{header_msg_id}",
                    repo_slug=repo["slug"],
                )

            # Step 3: Upload each matched asset in order via multi-socket MTProto
            cooldown = float(cfg.get("post_cooldown_s", 2.5))
            workers = int(cfg.get("upload_workers", 8))
            badge = "BETA" if release.get("prerelease") else "STABLE"

            for pos, (idx, asset, local_path) in enumerate(downloaded_files):
                self._active_stage = "uploading"
                self._active_asset_name = asset["name"]
                assets_state[idx]["status"] = "uploading"
                await self.db.update_mirror_run(run_id, status="uploading", assets=assets_state)

                sha = assets_state[idx].get("sha256")
                sha_line = f"\nSHA-256: <code>{sha}</code>" if sha else ""
                verified_note = " · SHA-256 verified" if assets_state[idx].get("verified") else ""
                caption = (
                    f"<b>{html.escape(repo['slug'])}</b> · <code>{html.escape(release.get('tag_name', ''))}</code> [{badge}]\n"
                    f"<code>{html.escape(asset['name'])}</code> ({asset['size_human']}{verified_note}){sha_line}"
                )

                if dry_run:
                    for _ in range(5):
                        await asyncio.sleep(0.14)
                        step_b = max(1, asset["size"] // 5)
                        self._ul_meter.record(step_b)
                        transferred_total = min(run["total_bytes"], transferred_total + step_b)
                        await self.db.update_mirror_run(run_id, transferred_bytes=transferred_total)
                    msg_id = 6000 + run_id * 10 + idx
                else:
                    assert local_path is not None
                    bytes_since_db = 0

                    async def on_ul_chunk(n: int) -> None:
                        nonlocal transferred_total, bytes_since_db
                        self._ul_meter.record(n)
                        transferred_total = min(run["total_bytes"], transferred_total + n)
                        bytes_since_db += n
                        if bytes_since_db >= 4 * 1024 * 1024:
                            bytes_since_db = 0
                            await self.db.update_mirror_run(run_id, transferred_bytes=transferred_total)

                    msg_id = await self.tg.upload_and_send_file(
                        target_entity=target_entity,
                        file_path=local_path,
                        caption=caption,
                        workers=workers,
                        topic_id=repo.get("topic_id"),
                        on_chunk=on_ul_chunk,
                        on_flood=on_flood,
                        cancel_event=self._cancel_active,
                    )

                assets_state[idx]["status"] = "posted"
                assets_state[idx]["tg_message_id"] = msg_id
                await self.db.update_mirror_run(
                    run_id,
                    assets=assets_state,
                    transferred_bytes=min(run["total_bytes"], transferred_total),
                )
                await self.emit_event(
                    "info",
                    f"{'[DRY RUN] ' if dry_run else ''}Uploaded {asset['name']} ({asset['size_human']}) -> msg #{msg_id}",
                    repo_slug=repo["slug"],
                )

                if pos < len(downloaded_files) - 1:
                    await asyncio.sleep(0.25 if dry_run else cooldown)

            final_status = "dry_run" if dry_run else "completed"
            await self.db.update_mirror_run(
                run_id,
                status=final_status,
                assets=assets_state,
                transferred_bytes=run["total_bytes"],
                completed_at=time.time(),
                error_message=None,
            )
            await self.emit_event(
                "info",
                f"{'[DRY RUN] ' if dry_run else ''}Finished mirroring {repo['slug']} {release.get('tag_name')} ({len(matched)} asset(s))",
                repo_slug=repo["slug"],
            )

        except Exception as exc:
            await self.db.update_mirror_run(run_id, status="failed", error_message=str(exc))
            await self.emit_event("error", f"Mirror failed for {repo['slug']} {release.get('tag_name')}: {exc}", repo_slug=repo["slug"])
            if not dry_run:
                attempts = await self.db.count_failed_attempts(repo["id"], int(release["id"]))
                if attempts >= MAX_AUTO_ATTEMPTS:
                    await self.emit_event(
                        "warn",
                        f"Stopped auto-retrying {repo['slug']} {release.get('tag_name')} after {attempts} failed "
                        "attempts. Fix the cause, then click Re-mirror (it resumes without reposting).",
                        repo_slug=repo["slug"],
                    )
        finally:
            if not cfg.get("keep_downloads") and run_dir.exists():
                shutil.rmtree(run_dir, ignore_errors=True)

    # ---------- Telemetry Snapshot ----------

    async def build_snapshot(self) -> dict[str, Any]:
        cfg = load_config()
        repos = await self.db.list_repos()
        runs = await self.db.list_mirror_runs(limit=60, include_seen=False)
        active = await self.db.get_mirror_run(self._active_run["id"]) if self._active_run else None

        next_poll_in = None
        if cfg.get("poll_enabled") and self._next_poll_at:
            next_poll_in = max(0, int(self._next_poll_at - time.time()))

        return {
            "type": "snapshot",
            "account": self.tg.status(),
            "github": {
                **self.gh.rate_limit,
                "has_token": bool(str(cfg.get("github_token") or "").strip()),
            },
            "watcher": {
                "enabled": bool(cfg.get("poll_enabled")),
                "interval_seconds": int(cfg.get("poll_interval_seconds", 300)),
                "polling_now": self._polling_now,
                "next_poll_in": next_poll_in,
                "queue_depth": self._queue.qsize(),
                "default_channel_id": cfg.get("default_channel_id") or "me",
                "default_channel_title": cfg.get("default_channel_title") or "Saved Messages",
            },
            "transfer": {
                "active_run": active,
                "stage": self._active_stage,
                "asset_name": self._active_asset_name,
                "download_mbps": self._dl_meter.mbps(),
                "upload_mbps": self._ul_meter.mbps(),
                "active_sockets": self.tg.active_sockets,
                "flood_wait_s": round(self.tg.flood_gate.remaining_seconds, 1),
            },
            "repos": repos,
            "runs": runs,
        }

    async def _push_snapshot(self) -> None:
        if not self._ws_clients:
            return
        await self.broadcast(await self.build_snapshot())

    async def _telemetry_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(0.5)
                if self._ws_clients:
                    await self._push_snapshot()
            except asyncio.CancelledError:
                return
            except Exception:
                pass
