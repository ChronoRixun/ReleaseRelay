from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from backend.app import _is_local_host, _is_local_origin, app
from backend.db import Database
from backend.github_client import (
    GitHubClient,
    match_asset_filters,
    normalize_slug,
    parse_sha256sums,
)
from backend.mtproto import SharedFloodGate, TelegramRelay
from backend.pipeline import ReleasePipeline, format_release_header_html


def test_normalize_slug():
    assert normalize_slug("ChronoRixun/show26-pc") == "ChronoRixun/show26-pc"
    assert normalize_slug("https://github.com/ChronoRixun/show26-pc/") == "ChronoRixun/show26-pc"
    assert normalize_slug("https://github.com/ChronoRixun/show-pc-launcher.git") == "ChronoRixun/show-pc-launcher"
    with pytest.raises(ValueError):
        normalize_slug("not-a-valid-slug")


def test_asset_filtering_show26_real_layout():
    assets = [
        {"id": 1, "name": "set.json", "size": 1200},
        {"id": 2, "name": "show26-pc-0.1.13.zip", "size": 528_000_000},
        {"id": 3, "name": "show26-python-0.1.7.zip", "size": 20_000_000},
        {"id": 4, "name": "show26-runtime-0.1.13.zip", "size": 186_000_000},
        {"id": 5, "name": "show26-server-0.1.10.zip", "size": 200_000},
        {"id": 6, "name": "show26-set.json", "size": 900},
        {"id": 7, "name": "show26-source-0.1.13.zip", "size": 320_000_000},
        {"id": 8, "name": "show26-tools-0.1.12.zip", "size": 800_000},
    ]

    matched, annotated = match_asset_filters(assets, include_globs="show26-pc-*.zip")
    assert [a["name"] for a in matched] == ["show26-pc-0.1.13.zip"]
    assert len(annotated) == 8

    # Include all zips except source & tools
    matched2, _ = match_asset_filters(assets, include_globs="*.zip", exclude_globs="*-source-*.zip, *-tools-*.zip")
    names2 = [a["name"] for a in matched2]
    assert "show26-pc-0.1.13.zip" in names2
    assert "show26-source-0.1.13.zip" not in names2
    assert "show26-tools-0.1.12.zip" not in names2
    assert "set.json" not in names2


def test_parse_sha256sums():
    sample = (
        "a" * 64 + "  show26-pc-0.1.13.zip\n"
        + "b" * 64 + " *dist/show-pc-1.7.0-win64-native-portable.zip\n"
        + "# comment line\n"
    )
    parsed = parse_sha256sums(sample)
    assert parsed["show26-pc-0.1.13.zip"] == "a" * 64
    assert parsed["show-pc-1.7.0-win64-native-portable.zip"] == "b" * 64


def test_flood_gate_deduplicates_concurrent_burst():
    gate = SharedFloodGate()
    new_flags = []
    for _ in range(16):
        _, is_new = gate.trigger(10, "FLOOD_WAIT", is_premium_wait=False)
        new_flags.append(is_new)
    assert new_flags.count(True) == 1
    assert len(gate.flood_events) == 1
    assert gate.remaining_seconds > 10.0


def test_localhost_guard_helpers():
    assert _is_local_host("127.0.0.1:8745") is True
    assert _is_local_host("localhost:8745") is True
    assert _is_local_host("evil.example.com:8745") is False
    assert _is_local_origin("http://127.0.0.1:8745") is True
    assert _is_local_origin("https://attacker.tld") is False


def test_format_release_header_html_escapes_safely():
    rel = {
        "tag_name": "set-v0.3.0-beta.7",
        "name": "Show23 <Beta> 7",
        "prerelease": True,
        "body": "## Changes\n- Fixed **crash** on <startup>",
    }
    matched = [{"name": "show23-emulator-0.3.0-beta.7.zip", "size": 21_400_000}]
    out = format_release_header_html("ChronoRixun/show23-pc", rel, matched)
    assert "[PRE-RELEASE · BETA]" in out
    assert "&lt;Beta&gt;" in out
    assert "&lt;startup&gt;" in out
    assert "show23-emulator-0.3.0-beta.7.zip" in out


def test_pipeline_dry_run_end_to_end(tmp_path: Path):
    async def _run():
        db = Database(tmp_path / "relay.db")
        await db.connect()
        gh = GitHubClient()
        await gh.start()
        tg = TelegramRelay()
        pipe = ReleasePipeline(db, gh, tg)
        await pipe.start()
        try:
            repo = await db.create_repo(
                {
                    "slug": "ChronoRixun/show26-pc",
                    "include_globs": "show26-pc-*.zip",
                    "exclude_globs": "",
                    "watch_stable": True,
                    "watch_prereleases": True,
                }
            )
            fake_release = {
                "id": 987654,
                "tag_name": "v0.1.13",
                "name": "v0.1.13",
                "prerelease": False,
                "body": "Release notes test",
                "published_at": "2026-12-01T00:00:00Z",
                "assets": [
                    {"id": 1, "name": "show26-pc-0.1.13.zip", "size": 10_000_000, "browser_download_url": "https://example.invalid/a"},
                    {"id": 2, "name": "show26-source-0.1.13.zip", "size": 90_000_000, "browser_download_url": "https://example.invalid/b"},
                ],
            }
            run = await pipe.enqueue_release_mirror(repo, fake_release, dry_run=True)

            for _ in range(50):
                cur = await db.get_mirror_run(run["id"])
                assert cur is not None
                if cur["status"] in ("dry_run", "failed"):
                    break
                await asyncio.sleep(0.15)

            final = await db.get_mirror_run(run["id"])
            assert final is not None
            assert final["status"] == "dry_run", f"Unexpected status {final['status']}: {final.get('error_message')}"
            assert final["header_msg_id"] is not None
            assert len(final["assets"]) == 1
            assert final["assets"][0]["name"] == "show26-pc-0.1.13.zip"
            assert final["assets"][0]["status"] == "posted"
        finally:
            await pipe.stop()
            await gh.close()
            await db.close()

    asyncio.run(_run())


def test_middleware_rejects_external_host():
    with TestClient(app) as client:
        ok = client.get("/api/health", headers={"host": "127.0.0.1:8745"})
        assert ok.status_code == 200
        bad = client.get("/api/health", headers={"host": "evil.example.com"})
        assert bad.status_code == 403
