from __future__ import annotations

import asyncio
import hashlib
import math
import random
import time
from pathlib import Path
from typing import Any, Awaitable, Callable

import re

from telethon import TelegramClient, errors, events, functions, types, utils
from telethon.crypto import aes as tg_aes
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.tl.functions.upload import SaveBigFilePartRequest, SaveFilePartRequest
from telethon.tl.types import Channel, Chat, DocumentAttributeFilename, InputFile, InputFileBig

from .config import (
    BIG_FILE_THRESHOLD,
    BOT_SESSION_PATH,
    CHUNK_SIZE,
    FREE_MAX_BYTES,
    PREMIUM_MAX_BYTES,
    USER_SESSION_PATH,
    load_config,
    save_config,
)

# Retryable 5xx / transient RPC errors (incorporating TeleFreight audit lesson #4)
TRANSIENT_RPC_ERRORS: tuple[type[BaseException], ...] = tuple(
    cls
    for cls in (
        getattr(errors, "ServerError", None),
        getattr(errors, "RpcCallFailError", None),
        getattr(errors, "TimedOutError", None),
        getattr(errors, "TimeoutError", None),
        getattr(errors, "InternalServerError", None),
    )
    if cls is not None
)

# Expired / invalid uploaded file_id errors (TeleFreight audit lesson #1)
EXPIRED_UPLOAD_ERRORS: tuple[type[BaseException], ...] = tuple(
    cls
    for cls in (
        getattr(errors, "FilePartsInvalidError", None),
        getattr(errors, "FilePartMissingError", None),
        getattr(errors, "FileIdInvalidError", None),
        getattr(errors, "FilePartEmptyError", None),
        getattr(errors, "Md5ChecksumInvalidError", None),
    )
    if cls is not None
)


_TME_PRIVATE_RE = re.compile(r"^(?:https?://)?(?:www\.)?t\.me/c/(\d+)(?:/\d+)*/?(?:\?.*)?$", re.IGNORECASE)
_TME_PUBLIC_RE = re.compile(r"^(?:https?://)?(?:www\.)?t\.me/([A-Za-z0-9_]{4,})(?:/\d+)?/?(?:\?.*)?$", re.IGNORECASE)


def normalize_target(raw: str) -> str:
    """
    Accept a channel as 'me', @username, -100... ID, or a t.me link copied from Telegram
    (t.me/c/1234567890/5 for private channels, t.me/name for public ones).
    """
    t = raw.strip()
    m = _TME_PRIVATE_RE.match(t)
    if m:
        return f"-100{m.group(1)}"
    m = _TME_PUBLIC_RE.match(t)
    if m and m.group(1).lower() not in ("c", "joinchat", "addlist", "share"):
        return f"@{m.group(1)}"
    return t


def _can_post(ent: Any) -> bool:
    if not isinstance(ent, Channel):
        return isinstance(ent, Chat)
    rights = getattr(ent, "admin_rights", None)
    return bool(
        getattr(ent, "creator", False)
        or (rights and getattr(rights, "post_messages", False))
        or (getattr(ent, "megagroup", False) and not getattr(ent, "left", False))
    )


class SharedFloodGate:
    """Deduplicated FloodWait gate so concurrent sockets never multiply-trigger stepdowns."""

    def __init__(self) -> None:
        self.resume_at: float = 0.0
        self.last_reason: str = ""
        self._last_recorded_at: float = 0.0
        self.flood_events: list[float] = []

    @property
    def remaining_seconds(self) -> float:
        return max(0.0, self.resume_at - time.time())

    @property
    def is_active(self) -> bool:
        return self.remaining_seconds > 0.05

    def trigger(self, seconds: int, reason: str, is_premium_wait: bool = False) -> tuple[float, bool]:
        """Returns (wait_seconds, is_new_window). Deduplicates bursts within 2s or active window."""
        now = time.time()
        margin = 0.5 if (is_premium_wait and seconds <= 15) else 3.0
        wait_s = max(1.0, float(seconds)) + margin
        target = now + wait_s

        is_new_window = (not self.is_active) and (now - self._last_recorded_at > 2.0)
        if target > self.resume_at:
            self.resume_at = target
        self.last_reason = reason

        if is_new_window:
            self._last_recorded_at = now
            self.flood_events = [t for t in self.flood_events if now - t < 600]
            self.flood_events.append(now)

        return wait_s, is_new_window

    async def wait_if_needed(self, cancel_event: asyncio.Event | None = None) -> None:
        while True:
            rem = self.remaining_seconds
            if rem <= 0.05:
                return
            if cancel_event and cancel_event.is_set():
                raise asyncio.CancelledError("Cancelled during FloodWait")
            await asyncio.sleep(min(0.5, rem))


class MTProtoUploadPool:
    """Home-DC multi-socket MTProtoSender pool with timeouts and clean teardown."""

    def __init__(self, client: TelegramClient, max_sockets: int = 12) -> None:
        self.client = client
        self.max_sockets = max(1, max_sockets)
        self._senders: list[MTProtoSender] = []
        self._available: asyncio.Queue[MTProtoSender] = asyncio.Queue()
        self._lock = asyncio.Lock()
        self._active_count = 0

    @property
    def active_sockets(self) -> int:
        return self._active_count

    async def _create_sender(self) -> MTProtoSender:
        session = self.client.session
        sender = MTProtoSender(
            session.auth_key,
            loggers=self.client._log,
            retries=5,
            delay=1,
            auto_reconnect=True,
        )
        await sender.connect(
            self.client._connection(
                session.server_address,
                session.port,
                session.dc_id,
                loggers=self.client._log,
                proxy=self.client._proxy,
                local_addr=self.client._local_addr,
            )
        )
        init_req = functions.InitConnectionRequest(
            api_id=self.client.api_id,
            device_model="ReleaseRelay Worker",
            system_version="Windows 11",
            app_version="1.0.0",
            system_lang_code="en",
            lang_pack="",
            lang_code="en",
            query=functions.help.GetConfigRequest(),
        )
        await sender.send(
            functions.InvokeWithLayerRequest(
                LAYER,
                functions.InvokeWithoutUpdatesRequest(init_req),
            )
        )
        return sender

    async def acquire(self) -> MTProtoSender:
        try:
            sender = self._available.get_nowait()
            self._active_count += 1
            return sender
        except asyncio.QueueEmpty:
            pass

        async with self._lock:
            if len(self._senders) < self.max_sockets:
                sender = await self._create_sender()
                self._senders.append(sender)
                self._active_count += 1
                return sender

        sender = await self._available.get()
        self._active_count += 1
        return sender

    async def release(self, sender: MTProtoSender, broken: bool = False) -> None:
        self._active_count = max(0, self._active_count - 1)
        if broken:
            async with self._lock:
                if sender in self._senders:
                    self._senders.remove(sender)
            try:
                await sender.disconnect()
            except Exception:
                pass
            return
        await self._available.put(sender)

    async def close(self) -> None:
        async with self._lock:
            senders = list(self._senders)
            self._senders.clear()
        for s in senders:
            try:
                await s.disconnect()
            except Exception:
                pass
        while not self._available.empty():
            try:
                self._available.get_nowait()
            except asyncio.QueueEmpty:
                break
        self._active_count = 0


class TelegramRelay:
    """Manages either a Telegram User session OR Bot MTProto session + multi-socket uploads."""

    def __init__(self) -> None:
        self.client: TelegramClient | None = None
        self._pool: MTProtoUploadPool | None = None
        self._me: Any = None
        self._auth_mode: str = "user"
        self._pending_phone: str | None = None
        self._pending_code_hash: str | None = None
        self._awaiting_2fa: bool = False
        self._channels_cache: list[dict[str, Any]] = []
        self._bot_handler_client: TelegramClient | None = None
        self._lock = asyncio.Lock()
        self.flood_gate = SharedFloodGate()

    @property
    def cryptg_enabled(self) -> bool:
        return bool(getattr(tg_aes, "cryptg", None))

    @property
    def is_bot(self) -> bool:
        return bool(getattr(self._me, "bot", False))

    @property
    def is_premium(self) -> bool:
        return bool(getattr(self._me, "premium", False)) and not self.is_bot

    @property
    def max_file_bytes(self) -> int:
        if self._me is not None and self.is_premium:
            return PREMIUM_MAX_BYTES
        return FREE_MAX_BYTES

    @property
    def active_sockets(self) -> int:
        return self._pool.active_sockets if self._pool else 0

    async def startup(self) -> None:
        cfg = load_config()
        api_id = cfg.get("api_id")
        api_hash = str(cfg.get("api_hash") or "").strip()
        mode = cfg.get("auth_mode") or "user"
        self._auth_mode = mode
        if not api_id or not api_hash:
            return

        if mode == "bot" and cfg.get("bot_token"):
            try:
                await self.login_bot(int(api_id), api_hash, str(cfg["bot_token"]))
            except Exception:
                self._me = None
        elif mode == "user" and USER_SESSION_PATH.with_suffix(".session").is_file():
            try:
                await self._ensure_client(int(api_id), api_hash, "user")
                assert self.client is not None
                if await self.client.is_user_authorized():
                    self._me = await self.client.get_me()
            except Exception:
                self._me = None

    async def shutdown(self) -> None:
        await self._close_pool()
        if self.client and self.client.is_connected():
            await self.client.disconnect()
        self.client = None

    async def _close_pool(self) -> None:
        if self._pool:
            await self._pool.close()
            self._pool = None

    async def _ensure_client(self, api_id: int, api_hash: str, mode: str) -> TelegramClient:
        session_path = BOT_SESSION_PATH if mode == "bot" else USER_SESSION_PATH
        if self.client is not None and self._auth_mode == mode:
            if not self.client.is_connected():
                await self.client.connect()
            return self.client

        await self._close_pool()
        if self.client and self.client.is_connected():
            await self.client.disconnect()

        self._auth_mode = mode
        self.client = TelegramClient(
            str(session_path),
            api_id,
            api_hash,
            device_model="ReleaseRelay",
            system_version="Windows 11",
            app_version="1.0.0",
            flood_sleep_threshold=0,
        )
        await self.client.connect()
        return self.client

    async def configure_credentials(self, api_id: int, api_hash: str, auth_mode: str = "user") -> dict[str, Any]:
        async with self._lock:
            save_config({"api_id": api_id, "api_hash": api_hash.strip(), "auth_mode": auth_mode})
            await self._close_pool()
            if self.client and self.client.is_connected():
                await self.client.disconnect()
            self.client = None
            self._me = None
            await self._ensure_client(api_id, api_hash.strip(), auth_mode)
            assert self.client is not None
            if await self.client.is_user_authorized():
                self._me = await self.client.get_me()
            return self.status()

    async def login_bot(self, api_id: int | None, api_hash: str | None, bot_token: str) -> dict[str, Any]:
        async with self._lock:
            cfg = load_config()
            eff_id = int(api_id or cfg.get("api_id") or 0)
            eff_hash = (api_hash or str(cfg.get("api_hash") or "")).strip()
            if not eff_id or not eff_hash:
                raise ValueError("API ID and API Hash from my.telegram.org are required for MTProto (even with a bot token).")
            clean_token = bot_token.strip()
            save_config({
                "api_id": eff_id,
                "api_hash": eff_hash,
                "bot_token": clean_token,
                "auth_mode": "bot",
            })
            client = await self._ensure_client(eff_id, eff_hash, "bot")
            await client.start(bot_token=clean_token)
            self._me = await client.get_me()
            self._channels_cache = []
            self._watch_bot_channels(client)
            return self.status()

    # ---------- Bot channel discovery ----------
    # Bots can't list their chats, but Telegram sends them an update when they are made an
    # admin of a channel (and for every post in it). Remember those channels for the picker.

    def _watch_bot_channels(self, client: TelegramClient) -> None:
        if self._bot_handler_client is client:
            return
        client.add_event_handler(self._on_bot_update, events.Raw)
        self._bot_handler_client = client

    def _bot_known_channels(self) -> list[dict[str, Any]]:
        known = load_config().get("bot_known_channels") or {}
        if not self._me or known.get("bot_id") != self._me.id:
            return []
        return list(known.get("channels") or [])

    def _save_bot_known_channels(self, channels: list[dict[str, Any]]) -> None:
        if self._me is not None:
            save_config({"bot_known_channels": {"bot_id": self._me.id, "channels": channels}})

    async def _on_bot_update(self, update: Any) -> None:
        try:
            if not self.is_bot or self.client is None:
                return
            channel_id: int | None = None
            removed = False
            is_post = False
            if isinstance(update, types.UpdateChannelParticipant):
                if update.user_id != self._me.id:
                    return
                channel_id = update.channel_id
                np = update.new_participant
                removed = np is None or isinstance(
                    np, (types.ChannelParticipantLeft, types.ChannelParticipantBanned)
                )
            elif isinstance(update, types.UpdateChannel):
                channel_id = update.channel_id
            elif isinstance(update, (types.UpdateNewChannelMessage, types.UpdateEditChannelMessage)):
                peer = getattr(update.message, "peer_id", None)
                if isinstance(peer, types.PeerChannel):
                    channel_id = peer.channel_id
                    is_post = True
            if channel_id is None:
                return

            marked = str(utils.get_peer_id(types.PeerChannel(channel_id)))
            channels = [c for c in self._bot_known_channels() if c["id"] != marked]
            if is_post and len(channels) != len(self._bot_known_channels()):
                return  # already known; don't look it up again for every post
            if not removed:
                try:
                    ent = await self.client.get_entity(types.PeerChannel(channel_id))
                except Exception:
                    ent = None  # no longer a member
                if ent is not None and _can_post(ent):
                    channels.append(self._channel_entry(ent))
            self._save_bot_known_channels(channels)
        except Exception:
            pass

    @staticmethod
    def _channel_entry(ent: Any) -> dict[str, Any]:
        marked = str(utils.get_peer_id(ent))
        return {
            "id": marked,
            "title": getattr(ent, "title", None) or marked,
            "username": getattr(ent, "username", None) or "",
            "kind": "supergroup" if getattr(ent, "megagroup", False) else "channel",
        }

    def remember_bot_channel(self, ent: Any) -> None:
        """Add a channel the bot was just verified to post in to the picker list."""
        if not self.is_bot or not isinstance(ent, Channel):
            return
        entry = self._channel_entry(ent)
        channels = [c for c in self._bot_known_channels() if c["id"] != entry["id"]]
        self._save_bot_known_channels(channels + [entry])

    async def start_user_login(self, phone: str) -> dict[str, Any]:
        async with self._lock:
            cfg = load_config()
            if not cfg.get("api_id") or not cfg.get("api_hash"):
                raise ValueError("Save your API ID and API Hash first (from my.telegram.org/apps).")
            save_config({"auth_mode": "user", "phone": phone.strip()})
            client = await self._ensure_client(int(cfg["api_id"]), str(cfg["api_hash"]), "user")
            sent = await client.send_code_request(phone.strip())
            self._pending_phone = phone.strip()
            self._pending_code_hash = sent.phone_code_hash
            self._awaiting_2fa = False
            return {"step": "code_sent", "phone": phone.strip()}

    async def verify_user_login(self, code: str, password: str | None = None) -> dict[str, Any]:
        async with self._lock:
            if not self.client:
                raise ValueError("No active login session. Send a login code first.")
            if self._awaiting_2fa:
                if not password:
                    raise ValueError("Two-step verification password is required.")
                self._me = await self.client.sign_in(password=password)
                self._awaiting_2fa = False
                self._pending_code_hash = None
                return {"step": "authorized", "status": self.status()}

            if not self._pending_phone or not self._pending_code_hash:
                raise ValueError("No pending OTP verification. Request a login code first.")

            try:
                self._me = await self.client.sign_in(
                    phone=self._pending_phone,
                    code=code.strip(),
                    phone_code_hash=self._pending_code_hash,
                )
                self._pending_code_hash = None
                return {"step": "authorized", "status": self.status()}
            except errors.SessionPasswordNeededError:
                if password:
                    self._me = await self.client.sign_in(password=password)
                    self._awaiting_2fa = False
                    self._pending_code_hash = None
                    return {"step": "authorized", "status": self.status()}
                self._awaiting_2fa = True
                return {"step": "2fa_required"}

    async def logout(self) -> dict[str, Any]:
        async with self._lock:
            await self._close_pool()
            if self.client and self.client.is_connected():
                try:
                    if not self.is_bot:
                        await self.client.log_out()
                    else:
                        await self.client.disconnect()
                except Exception:
                    await self.client.disconnect()
            self.client = None
            self._me = None
            self._channels_cache = []
            self._pending_code_hash = None
            self._awaiting_2fa = False
            if self._auth_mode == "bot":
                save_config({"bot_token": ""})
            return self.status()

    async def list_channels(self, refresh: bool = False) -> list[dict[str, Any]]:
        if not self.client or not self._me:
            return []
        if self.is_bot:
            # Bots cannot list their chats; show the channels this bot has been made admin of
            return self._bot_known_channels()
        if self._channels_cache and not refresh:
            return self._channels_cache

        channels: list[dict[str, Any]] = [
            {
                "id": "me",
                "title": "Saved Messages",
                "username": getattr(self._me, "username", None) or "",
                "kind": "saved",
            }
        ]
        async for dialog in self.client.iter_dialogs():
            ent = dialog.entity
            if isinstance(ent, Channel):
                can_post = bool(
                    getattr(ent, "creator", False)
                    or (ent.admin_rights and getattr(ent.admin_rights, "post_messages", False))
                    or getattr(ent, "megagroup", False)
                )
                if not can_post:
                    continue
                channels.append(
                    {
                        "id": str(dialog.id),
                        "title": dialog.name or str(dialog.id),
                        "username": getattr(ent, "username", None) or "",
                        "kind": "supergroup" if getattr(ent, "megagroup", False) else "channel",
                    }
                )
            elif isinstance(ent, Chat):
                channels.append(
                    {
                        "id": str(dialog.id),
                        "title": dialog.name or str(dialog.id),
                        "username": "",
                        "kind": "group",
                    }
                )
        self._channels_cache = channels
        return channels

    async def resolve_target(self, target: str) -> tuple[Any, str]:
        """Resolve @username, -100... ID, or 'me' and return (input_entity, display_title)."""
        if self.client is None or self._me is None:
            raise ValueError("Telegram is not signed in. Connect the bot (or a user) in Settings first.")
        t = normalize_target(target)
        if t == "me":
            if self.is_bot:
                raise ValueError("Bots do not have 'Saved Messages'. Enter a @channel username or -100... channel ID.")
            return "me", "Saved Messages"
        try:
            ent_id = int(t)
        except ValueError:
            ent_id = None
        try:
            ent = await self.client.get_entity(ent_id if ent_id is not None else t)
        except (errors.ChannelPrivateError, errors.ChannelInvalidError) as exc:
            raise ValueError(
                f"Can't reach {t}: add the {'bot' if self.is_bot else 'account'} to the channel as an admin first."
            ) from exc
        except (ValueError, errors.UsernameNotOccupiedError, errors.UsernameInvalidError) as exc:
            raise ValueError(
                f"Can't find {t}. Use the channel's @username, its -100... ID, or a post link copied from it."
            ) from exc
        if not _can_post(ent):
            raise ValueError(
                f"{getattr(ent, 'title', t)} found, but this {'bot' if self.is_bot else 'account'} "
                "can't post there. Make it an admin with 'Post Messages'."
            )
        title = getattr(ent, "title", None) or getattr(ent, "username", None) or str(t)
        return ent, str(title)

    def _get_pool(self) -> MTProtoUploadPool:
        assert self.client is not None
        cfg = load_config()
        cap = int(cfg.get("max_total_sockets", 12))
        if self._pool is None or self._pool.client is not self.client:
            self._pool = MTProtoUploadPool(self.client, max_sockets=cap)
        else:
            self._pool.max_sockets = cap
        return self._pool

    async def upload_and_send_file(self, *args: Any, **kwargs: Any) -> int:
        """
        Multi-socket upload + send_file with expired-handle recovery and FloodWait shield.

        The extra upload connections get no keep-alive pings (Telethon only pings its main
        connection), so Telegram drops them once idle and Telethon keeps reconnecting them
        ("Server closed the connection" in the console). Close them after every file.
        """
        try:
            return await self._upload_and_send_file(*args, **kwargs)
        finally:
            await self._close_pool()

    async def _upload_and_send_file(
        self,
        target_entity: Any,
        file_path: Path,
        caption: str,
        workers: int = 8,
        topic_id: int | None = None,
        on_chunk: Callable[[int], Awaitable[None]] | None = None,
        on_flood: Callable[[int, bool, bool], Awaitable[None]] | None = None,
        cancel_event: asyncio.Event | None = None,
    ) -> int:
        assert self.client is not None
        file_size = file_path.stat().st_size
        if file_size > self.max_file_bytes:
            raise ValueError(
                f"{file_path.name} ({file_size / (1024*1024):.1f} MiB) exceeds account limit "
                f"({self.max_file_bytes / (1024*1024):.0f} MiB)."
            )

        pool = self._get_pool()

        async def _upload_once() -> InputFileBig | InputFile:
            is_big = file_size > BIG_FILE_THRESHOLD
            total_chunks = max(1, math.ceil(file_size / CHUNK_SIZE)) if file_size > 0 else 1
            file_id = random.randrange(-(2**62), 2**62)
            md5_hex = ""
            if not is_big:
                def _md5() -> str:
                    h = hashlib.md5()
                    with open(file_path, "rb") as fh:
                        while b := fh.read(1024 * 1024):
                            h.update(b)
                    return h.hexdigest()

                md5_hex = await asyncio.to_thread(_md5)

            queue: asyncio.Queue[int] = asyncio.Queue()
            for idx in range(total_chunks):
                queue.put_nowait(idx)

            worker_count = max(1, min(workers, total_chunks, pool.max_sockets))
            fatal_err: list[BaseException] = []
            fatal_evt = asyncio.Event()

            async def worker() -> None:
                with open(file_path, "rb") as fh:
                    while not fatal_evt.is_set():
                        if cancel_event and cancel_event.is_set():
                            return
                        await self.flood_gate.wait_if_needed(cancel_event)
                        try:
                            chunk_idx = queue.get_nowait()
                        except asyncio.QueueEmpty:
                            return

                        fh.seek(chunk_idx * CHUNK_SIZE)
                        payload = fh.read(CHUNK_SIZE)
                        req = (
                            SaveBigFilePartRequest(file_id, chunk_idx, total_chunks, payload)
                            if is_big
                            else SaveFilePartRequest(file_id, chunk_idx, payload)
                        )

                        sent = False
                        attempt = 0
                        while attempt < 8 and not fatal_evt.is_set():
                            if cancel_event and cancel_event.is_set():
                                queue.task_done()
                                return
                            await self.flood_gate.wait_if_needed(cancel_event)
                            sender = await pool.acquire()
                            broken = False
                            try:
                                await asyncio.wait_for(sender.send(req), timeout=90.0)
                                sent = True
                                break
                            except errors.FloodPremiumWaitError as exc:
                                wait_s, is_new = self.flood_gate.trigger(exc.seconds, "FLOOD_PREMIUM_WAIT", True)
                                if on_flood:
                                    await on_flood(int(wait_s), True, is_new)
                                await self.flood_gate.wait_if_needed(cancel_event)
                            except errors.FloodWaitError as exc:
                                wait_s, is_new = self.flood_gate.trigger(exc.seconds, "FLOOD_WAIT", False)
                                if on_flood:
                                    await on_flood(int(wait_s), False, is_new)
                                await self.flood_gate.wait_if_needed(cancel_event)
                            except (ConnectionError, TimeoutError, OSError, asyncio.TimeoutError) + TRANSIENT_RPC_ERRORS:
                                broken = True
                                attempt += 1
                                await asyncio.sleep(min(2.0 * attempt, 12.0) + random.uniform(0.1, 0.5))
                            except Exception as exc:
                                broken = True
                                fatal_err.append(exc)
                                fatal_evt.set()
                                break
                            finally:
                                await pool.release(sender, broken=broken)

                        if sent and on_chunk:
                            await on_chunk(len(payload))
                        elif not sent and not fatal_evt.is_set() and not (cancel_event and cancel_event.is_set()):
                            fatal_err.append(RuntimeError(f"Chunk {chunk_idx} failed after {attempt} retries"))
                            fatal_evt.set()
                        queue.task_done()

            tasks = [asyncio.create_task(worker()) for _ in range(worker_count)]
            try:
                await asyncio.gather(*tasks)
            finally:
                for t in tasks:
                    if not t.done():
                        t.cancel()

            if cancel_event and cancel_event.is_set():
                raise asyncio.CancelledError("Upload cancelled")
            if fatal_err:
                raise fatal_err[0]
            if is_big:
                return InputFileBig(id=file_id, parts=total_chunks, name=file_path.name)
            return InputFile(id=file_id, parts=total_chunks, name=file_path.name, md5_checksum=md5_hex)

        handle = await _upload_once()
        reuploads = 0
        for attempt in range(1, 6):
            await self.flood_gate.wait_if_needed(cancel_event)
            try:
                kwargs: dict[str, Any] = {
                    "file": handle,
                    "caption": caption[:1024],
                    "parse_mode": "html",
                    "force_document": True,
                    "attributes": [DocumentAttributeFilename(file_path.name)],
                }
                if topic_id:
                    kwargs["reply_to"] = int(topic_id)
                msg = await self.client.send_file(target_entity, **kwargs)
                return int(msg.id)
            except errors.FloodWaitError as exc:
                wait_s, is_new = self.flood_gate.trigger(exc.seconds, "FLOOD_WAIT", False)
                if on_flood:
                    await on_flood(int(wait_s), False, is_new)
                await self.flood_gate.wait_if_needed(cancel_event)
            except EXPIRED_UPLOAD_ERRORS:
                if reuploads >= 2:
                    raise
                reuploads += 1
                handle = await _upload_once()
            except TRANSIENT_RPC_ERRORS:
                if attempt >= 5:
                    raise
                await asyncio.sleep(2.0 * attempt)

        raise RuntimeError(f"Failed to send {file_path.name} after retries")

    async def send_html_message(
        self,
        target_entity: Any,
        html_text: str,
        topic_id: int | None = None,
        on_flood: Callable[[int, bool, bool], Awaitable[None]] | None = None,
    ) -> int:
        assert self.client is not None
        for attempt in range(1, 5):
            await self.flood_gate.wait_if_needed()
            try:
                kwargs: dict[str, Any] = {"parse_mode": "html", "link_preview": False}
                if topic_id:
                    kwargs["reply_to"] = int(topic_id)
                msg = await self.client.send_message(target_entity, html_text[:4096], **kwargs)
                return int(msg.id)
            except errors.FloodWaitError as exc:
                wait_s, is_new = self.flood_gate.trigger(exc.seconds, "FLOOD_WAIT", False)
                if on_flood:
                    await on_flood(int(wait_s), False, is_new)
                await self.flood_gate.wait_if_needed()
            except TRANSIENT_RPC_ERRORS:
                if attempt >= 4:
                    raise
                await asyncio.sleep(2.0 * attempt)
        raise RuntimeError("Failed to post release announcement message")

    def status(self) -> dict[str, Any]:
        cfg = load_config()
        connected = bool(self.client and self.client.is_connected())
        authorized = bool(connected and self._me is not None)
        identity = None
        dc_id = None
        if authorized and self._me is not None:
            identity = {
                "id": self._me.id,
                "username": getattr(self._me, "username", None),
                "first_name": getattr(self._me, "first_name", "") or "",
                "is_bot": self.is_bot,
                "is_premium": self.is_premium,
            }
            if self.client and self.client.session:
                dc_id = self.client.session.dc_id

        return {
            "auth_mode": cfg.get("auth_mode") or "user",
            "has_credentials": bool(cfg.get("api_id") and cfg.get("api_hash")),
            "has_bot_token": bool(cfg.get("bot_token")),
            "api_id": cfg.get("api_id"),
            "phone": cfg.get("phone") or "",
            "connected": connected,
            "authorized": authorized,
            "awaiting_2fa": self._awaiting_2fa,
            "identity": identity,
            "dc_id": dc_id,
            "max_file_bytes": self.max_file_bytes,
            "cryptg_enabled": self.cryptg_enabled,
        }
