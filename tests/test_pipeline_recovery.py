"""Tests for retry, resume and polling behaviour, using fake GitHub and Telegram clients."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from backend.db import Database
from backend.models import UpdateRepoRequest
from backend.mtproto import SharedFloodGate
from backend.pipeline import (
    MAX_AUTO_ATTEMPTS,
    ReleasePipeline,
    format_release_header_html,
    markdown_to_telegram_html,
)


class FakeGitHub:
    def __init__(self, releases: list[dict[str, Any]] | None = None) -> None:
        self.releases = releases or []
        self.rate_limit = {"limit": None, "remaining": None, "reset_at": None, "authenticated": False}
        self.downloads: list[str] = []

    async def fetch_releases(self, slug: str, per_page: int = 20, etag: str | None = None):
        return False, 'W/"etag-1"', self.releases

    async def fetch_text_asset(self, asset: dict[str, Any]) -> str:
        return ""

    async def download_asset(self, asset, dest_path: Path, on_chunk=None, cancel_event=None) -> Path:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(b"x" * 16)
        self.downloads.append(asset["name"])
        return dest_path


class FakeTelegram:
    def __init__(self, authorized: bool = True, fail_uploads: set[str] | None = None) -> None:
        self.authorized = authorized
        self.fail_uploads = fail_uploads if fail_uploads is not None else set()
        self.max_file_bytes = 2000 * 1024 * 1024
        self.flood_gate = SharedFloodGate()
        self.active_sockets = 0
        self.headers: list[str] = []
        self.uploads: list[str] = []
        self._next_id = 100

    def status(self) -> dict[str, Any]:
        return {"authorized": self.authorized}

    async def resolve_target(self, target: str):
        return object(), "Test Channel"

    async def send_html_message(self, target_entity, html_text, topic_id=None, on_flood=None) -> int:
        self.headers.append(html_text)
        self._next_id += 1
        return self._next_id

    async def upload_and_send_file(self, target_entity, file_path: Path, caption: str, **kwargs) -> int:
        if file_path.name in self.fail_uploads:
            raise ConnectionError(f"simulated drop uploading {file_path.name}")
        self.uploads.append(file_path.name)
        self._next_id += 1
        return self._next_id


RELEASE = {
    "id": 4242,
    "tag_name": "v1.0.0",
    "name": "v1.0.0",
    "prerelease": False,
    "draft": False,
    "body": "Notes",
    "published_at": "2026-12-01T00:00:00Z",
    "assets": [
        {"id": 1, "name": "a.zip", "size": 16, "browser_download_url": "https://example.invalid/a"},
        {"id": 2, "name": "b.zip", "size": 16, "browser_download_url": "https://example.invalid/b"},
    ],
}


async def _setup(tmp_path: Path, gh: FakeGitHub, tg: FakeTelegram):
    db = Database(tmp_path / "relay.db")
    await db.connect()
    pipe = ReleasePipeline(db, gh, tg)  # type: ignore[arg-type]
    await pipe.start()
    repo = await db.create_repo({"slug": "owner/repo", "target_channel_id": "-1001", "target_channel_title": "Test"})
    return db, pipe, repo


async def _teardown(db: Database, pipe: ReleasePipeline) -> None:
    await pipe.stop()
    await db.close()


def test_failed_run_resumes_without_reposting(tmp_path: Path):
    async def _run():
        gh = FakeGitHub()
        tg = FakeTelegram(fail_uploads={"b.zip"})
        db, pipe, repo = await _setup(tmp_path, gh, tg)
        try:
            first = await pipe.enqueue_release_mirror(repo, RELEASE)
            await pipe._queue.join()
            assert (await db.get_mirror_run(first["id"]))["status"] == "failed"
            assert len(tg.headers) == 1 and tg.uploads == ["a.zip"]

            tg.fail_uploads.clear()
            second = await pipe.enqueue_release_mirror(repo, RELEASE)
            await pipe._queue.join()
            done = await db.get_mirror_run(second["id"])
            assert done["status"] == "completed", done.get("error_message")
            # Header and a.zip were not posted a second time
            assert len(tg.headers) == 1
            assert tg.uploads == ["a.zip", "b.zip"]
            assert gh.downloads.count("a.zip") == 1
            assert done["header_msg_id"] is not None
            assert all(a["status"] == "posted" and a["tg_message_id"] for a in done["assets"])

            # A completed release mirrored again on request is posted fresh (no resume)
            third = await pipe.enqueue_release_mirror(repo, RELEASE)
            await pipe._queue.join()
            assert (await db.get_mirror_run(third["id"]))["status"] == "completed"
            assert len(tg.headers) == 2
        finally:
            await _teardown(db, pipe)

    asyncio.run(_run())


def test_watcher_stops_retrying_after_cap(tmp_path: Path):
    async def _run():
        gh = FakeGitHub([RELEASE])
        tg = FakeTelegram(fail_uploads={"a.zip"})
        db, pipe, repo = await _setup(tmp_path, gh, tg)
        try:
            for _ in range(MAX_AUTO_ATTEMPTS):
                assert await pipe._poll_single_repo(await db.get_repo(repo["id"])) == 1
                # Something was queued, so the ETag is not stored: next poll refetches
                assert (await db.get_repo(repo["id"]))["etag"] == ""
                await pipe._queue.join()

            assert await db.count_failed_attempts(repo["id"], RELEASE["id"]) == MAX_AUTO_ATTEMPTS
            assert await pipe._poll_single_repo(await db.get_repo(repo["id"])) == 0
            assert (await db.get_repo(repo["id"]))["etag"] == 'W/"etag-1"'
            # Only one header was ever posted across all attempts
            assert len(tg.headers) == 1
            events = [e["message"] for e in await db.list_events()]
            assert any("Stopped auto-retrying" in m for m in events)
        finally:
            await _teardown(db, pipe)

    asyncio.run(_run())


def test_poll_waits_while_telegram_signed_out(tmp_path: Path):
    async def _run():
        gh = FakeGitHub([RELEASE])
        tg = FakeTelegram(authorized=False)
        db, pipe, repo = await _setup(tmp_path, gh, tg)
        try:
            assert await pipe._poll_single_repo(await db.get_repo(repo["id"])) == 0
            fresh = await db.get_repo(repo["id"])
            assert fresh["etag"] == ""
            assert "not signed in" in (fresh["last_error"] or "")
            assert await db.count_failed_attempts(repo["id"], RELEASE["id"]) == 0
            assert await db.list_mirror_runs() == []

            tg.authorized = True
            assert await pipe._poll_single_repo(await db.get_repo(repo["id"])) == 1
            await pipe._queue.join()
            assert len(tg.uploads) == 2
        finally:
            await _teardown(db, pipe)

    asyncio.run(_run())


def test_dry_run_does_not_mark_release_done(tmp_path: Path):
    async def _run():
        gh = FakeGitHub([RELEASE])
        tg = FakeTelegram()
        db, pipe, repo = await _setup(tmp_path, gh, tg)
        try:
            await pipe.enqueue_release_mirror(repo, RELEASE, dry_run=True)
            await pipe._queue.join()
            assert not await db.has_seen_release(repo["id"], RELEASE["id"])
            assert tg.headers == [] and tg.uploads == []
            # The watcher still mirrors it for real
            assert await pipe._poll_single_repo(await db.get_repo(repo["id"])) == 1
            await pipe._queue.join()
            assert len(tg.headers) == 1
        finally:
            await _teardown(db, pipe)

    asyncio.run(_run())


def test_oversized_asset_rejected_before_posting(tmp_path: Path):
    async def _run():
        gh = FakeGitHub()
        tg = FakeTelegram()
        tg.max_file_bytes = 10
        db, pipe, repo = await _setup(tmp_path, gh, tg)
        try:
            run = await pipe.enqueue_release_mirror(repo, RELEASE)
            await pipe._queue.join()
            failed = await db.get_mirror_run(run["id"])
            assert failed["status"] == "failed"
            assert "Too large" in failed["error_message"]
            assert tg.headers == [] and gh.downloads == []
        finally:
            await _teardown(db, pipe)

    asyncio.run(_run())


def test_topic_id_can_be_cleared(tmp_path: Path):
    async def _run():
        db, pipe, repo = await _setup(tmp_path, FakeGitHub(), FakeTelegram())
        try:
            await pipe.update_repo(repo["id"], UpdateRepoRequest(topic_id=7))
            assert (await db.get_repo(repo["id"]))["topic_id"] == 7
            # Fields not sent stay unchanged
            await pipe.update_repo(repo["id"], UpdateRepoRequest(post_notes=False))
            assert (await db.get_repo(repo["id"]))["topic_id"] == 7
            await pipe.update_repo(repo["id"], UpdateRepoRequest(topic_id=None))
            assert (await db.get_repo(repo["id"]))["topic_id"] is None
        finally:
            await _teardown(db, pipe)

    asyncio.run(_run())


def test_anonymous_poll_interval_floor(tmp_path: Path):
    async def _run():
        db, pipe, repo = await _setup(tmp_path, FakeGitHub(), FakeTelegram())
        try:
            for i in range(4):
                await db.create_repo({"slug": f"owner/repo{i}"})
            # 5 repos without a token -> at most 30 polls/hour -> every 600 s
            assert await pipe._effective_poll_interval({"poll_interval_seconds": 300}) == 600
            assert await pipe._effective_poll_interval({"poll_interval_seconds": 900}) == 900
            assert await pipe._effective_poll_interval(
                {"poll_interval_seconds": 300, "github_token": "x"}
            ) == 300
        finally:
            await _teardown(db, pipe)

    asyncio.run(_run())


def test_markdown_release_notes_render_as_telegram_html():
    md = (
        "## What's new\r\n"
        "- Fixed **crash** in `show26.exe` on <startup>\n"
        "  - nested & detail\n"
        "See [the guide](https://example.com/a?b=1&c=2).\n"
        "```\nif a < b:\n```\n"
        "__init__.py stays as is"
    )
    out = markdown_to_telegram_html(md)
    assert "<b>What&#x27;s new</b>" in out or "<b>What's new</b>" in out
    assert "• Fixed <b>crash</b> in <code>show26.exe</code> on &lt;startup&gt;" in out
    assert "    • nested &amp; detail" in out
    assert '<a href="https://example.com/a?b=1&amp;c=2">the guide</a>' in out
    assert "<code>if a &lt; b:</code>" in out
    assert "__init__.py stays as is" in out
    assert "```" not in out


def test_long_notes_shrink_instead_of_cutting_tags():
    rel = {
        "tag_name": "v1",
        "name": "v1",
        "prerelease": False,
        "body": "\n".join(f"- **item {i}** with `code{i}` and more text here" for i in range(400)),
    }
    out = format_release_header_html("o/r", rel, [{"name": "a.zip", "size": 1}], max_notes_chars=3800)
    assert len(out) <= 4096
    assert out.count("<b>") == out.count("</b>")
    assert out.count("<code>") == out.count("</code>")
    assert "(truncated)" in out
    assert out.rstrip().endswith("(1 B)")
