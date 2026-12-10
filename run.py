from __future__ import annotations

import os
import socket
import sys
import threading
import time
import webbrowser
from typing import IO

import uvicorn


def _acquire_instance_lock() -> IO[str] | None:
    """
    Hold an exclusive lock on the data folder for as long as this process runs.
    Two copies sharing one data folder lock each other's Telegram session and database.
    """
    from backend.config import DATA_DIR

    fh = open(DATA_DIR / ".instance.lock", "a+")
    try:
        if os.name == "nt":
            import msvcrt

            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        return None
    return fh


def _port_free(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind((host, port))
        except OSError:
            return False
    return True


def _set_console_title(title: str) -> None:
    """Name the console window/tab (shown in the Windows Terminal tab bar)."""
    if os.name == "nt":
        try:
            import ctypes

            ctypes.windll.kernel32.SetConsoleTitleW(title)
        except Exception:
            pass
    elif sys.stdout.isatty():
        sys.stdout.write(f"\33]0;{title}\a")
        sys.stdout.flush()


def main() -> None:
    host = os.environ.get("RELEASERELAY_HOST", "127.0.0.1")
    port = int(os.environ.get("RELEASERELAY_PORT", "8745"))
    open_browser = os.environ.get("RELEASERELAY_NO_BROWSER", "0") != "1"
    url = f"http://{host}:{port}"

    from backend.config import DATA_DIR

    url_file = DATA_DIR / ".instance.url"
    lock = _acquire_instance_lock()
    if lock is None:
        try:
            url = url_file.read_text(encoding="utf-8").strip() or url
        except OSError:
            pass
        print("ReleaseRelay is already running with this data folder.")
        print(f"Opening the existing dashboard: {url}")
        print("(To restart it, close the other ReleaseRelay window first.)")
        if open_browser:
            webbrowser.open(url)
        sys.exit(0)

    if not _port_free(host, port):
        print(f"Port {port} is in use by another program. Set RELEASERELAY_PORT to a free port.")
        sys.exit(1)

    url_file.write_text(url, encoding="utf-8")
    _set_console_title(f"ReleaseRelay :{port}")

    if open_browser:
        def _open() -> None:
            time.sleep(1.2)
            webbrowser.open(url)

        threading.Thread(target=_open, daemon=True).start()

    uvicorn.run("backend.app:app", host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
