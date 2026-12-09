from __future__ import annotations

import os
import tempfile

# Must run before any backend module is imported: keeps tests away from the real data/ folder
# (database, config.json with credentials, Telegram session files).
os.environ["RELEASERELAY_DATA_DIR"] = tempfile.mkdtemp(prefix="releaserelay-test-")
for _var in ("TG_API_ID", "TG_API_HASH", "TG_BOT_TOKEN", "GITHUB_TOKEN"):
    os.environ.pop(_var, None)
