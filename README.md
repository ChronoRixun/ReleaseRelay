# ReleaseRelay

Self-hosted GitHub Releases &rarr; Telegram Channel mirror with a local web dashboard, live asset glob filtering, SHA-256 verification, and multi-socket MTProto uploads.

Built for distributing release packages to users who can reach Telegram reliably even when GitHub or Discord are blocked or degraded.

## Why MTProto instead of the Telegram Bot HTTP API?

Telegram's standard HTTP Bot API hard-caps uploads at **50 MB**. ReleaseRelay speaks **MTProto** via Telethon + `cryptg` (C-accelerated AES-IGE), which supports:

- **Bot Token over MTProto:** up to **2 GB per file**, revocable via `@BotFather`, no personal phone/2FA session required.
- **Personal User Session:** up to **2 GB** (standard) or **4 GB** (Telegram Premium), with built-in channel picker.

Both auth modes are supported in the Settings drawer.

## Features

- **Multi-Repo Watcher:** Add, edit, pause, or remove any `owner/repo` live from the dashboard. Uses `If-None-Match` ETags so unchanged GitHub polls (`304 Not Modified`) consume **0 API rate-limit quota**.
- **Stable & Pre-release Routing:** Independently toggle Stable releases and Pre-releases (betas) per repo, with optional channel or Supergroup Forum Topic overrides.
- **Live Asset Glob Filtering:** Configure per-repo include/exclude wildcards (e.g. `show26-pc-*.zip` or exclude `*-source-*.zip, *.json`) and preview exact matches against the latest GitHub release before saving.
- **Self-Contained Telegram Posts:** Formats a clean release header card with `[STABLE]` / `[BETA]` tags and release notes so users never need to click out to GitHub, followed by the matched assets in order.
- **Automatic SHA-256 Verification:** If the release includes a `SHA256SUMS.txt` file, downloaded assets are verified before uploading even if `SHA256SUMS.txt` itself is excluded from mirroring.
- **Safe First-Add & On-Demand Backfill:** Seeding marks existing releases as seen by default so adding a repo never spams historical releases; browse any repo's **Release Explorer** to backfill or **Dry-Run** mirror specific tags on demand.

## Quick Start (Windows)

Double-click `start.bat`, or run:

```bash
.venv\Scripts\python.exe run.py
```

Then open http://127.0.0.1:8745.

## Environment Variables (Optional)

- `RELEASERELAY_HOST` (default `127.0.0.1`)
- `RELEASERELAY_PORT` (default `8745`)
- `RELEASERELAY_NO_BROWSER=1` (skip auto-opening browser)
- `TG_API_ID`, `TG_API_HASH`, `TG_BOT_TOKEN`, `GITHUB_TOKEN` (optional env overrides; all settings can also be entered in the web UI and are saved locally in `data/config.json`)
