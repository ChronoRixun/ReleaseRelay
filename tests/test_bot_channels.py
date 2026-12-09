"""Bot-mode channel handling: post links as targets, and discovering channels the bot administers."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from telethon.tl import types

from backend.config import load_config, save_config
from backend.mtproto import TelegramRelay, normalize_target


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("https://t.me/c/1234567890/1234567890", "-1001234567890"),
        ("t.me/c/1234567890", "-1001234567890"),
        ("https://t.me/show_releases", "@show_releases"),
        ("https://t.me/show_releases/12", "@show_releases"),
        ("@show_releases", "@show_releases"),
        ("-1001234567890", "-1001234567890"),
        ("me", "me"),
    ],
)
def test_normalize_target(raw, expected):
    assert normalize_target(raw) == expected


def _channel(cid: int, title: str, post: bool) -> types.Channel:
    rights = types.ChatAdminRights(post_messages=True) if post else None
    return types.Channel(
        id=cid, title=title, photo=types.ChatPhotoEmpty(), date=None,
        access_hash=1, admin_rights=rights, broadcast=True,
    )


class FakeClient:
    def __init__(self, entities: dict[int, types.Channel]) -> None:
        self.entities = entities

    async def get_entity(self, peer):
        ent = self.entities.get(peer.channel_id)
        if ent is None:
            raise ValueError("not a member")
        return ent

    def is_connected(self) -> bool:
        return True


def _bot_relay(entities) -> TelegramRelay:
    tg = TelegramRelay()
    tg.client = FakeClient(entities)  # type: ignore[assignment]
    tg._me = SimpleNamespace(id=777, bot=True, premium=False, username="relay_bot", first_name="Relay")
    save_config({"bot_known_channels": {}})
    return tg


def test_bot_discovers_channel_when_made_admin():
    async def _run():
        tg = _bot_relay({1234567890: _channel(1234567890, "Show Releases", post=True), 1234567891: _channel(1234567891, "Read Only", post=False)})

        promoted = types.UpdateChannelParticipant(
            channel_id=1234567890, date=None, actor_id=1, user_id=777, qts=0,
            new_participant=types.ChannelParticipantAdmin(
                user_id=777, promoted_by=1, date=None,
                admin_rights=types.ChatAdminRights(post_messages=True),
            ),
        )
        await tg._on_bot_update(promoted)
        # A post in a channel where the bot can't post is ignored
        msg = types.Message(id=1, peer_id=types.PeerChannel(1234567891), date=None, message="hi")
        await tg._on_bot_update(types.UpdateNewChannelMessage(message=msg, pts=1, pts_count=1))
        # Someone else being promoted is ignored
        other = types.UpdateChannelParticipant(
            channel_id=1234567891, date=None, actor_id=1, user_id=999, qts=0,
        )
        await tg._on_bot_update(other)

        chans = await tg.list_channels()
        assert chans == [{"id": "-1001234567890", "title": "Show Releases", "username": "", "kind": "channel"}]

        # Removed from the channel -> forgotten
        await tg._on_bot_update(
            types.UpdateChannelParticipant(
                channel_id=1234567890, date=None, actor_id=1, user_id=777, qts=0,
                prev_participant=types.ChannelParticipantAdmin(
                    user_id=777, promoted_by=1, date=None, admin_rights=types.ChatAdminRights(),
                ),
                new_participant=types.ChannelParticipantLeft(peer=types.PeerUser(777)),
            )
        )
        assert await tg.list_channels() == []

    asyncio.run(_run())


def test_known_channels_belong_to_one_bot():
    async def _run():
        tg = _bot_relay({1234567890: _channel(1234567890, "Show Releases", post=True)})
        msg = types.Message(id=1, peer_id=types.PeerChannel(1234567890), date=None, message="hi")
        await tg._on_bot_update(types.UpdateNewChannelMessage(message=msg, pts=1, pts_count=1))
        assert len(await tg.list_channels()) == 1
        assert load_config()["bot_known_channels"]["bot_id"] == 777

        tg._me = SimpleNamespace(id=888, bot=True, premium=False, username="other_bot", first_name="Other")
        assert await tg.list_channels() == []

    asyncio.run(_run())


def test_verified_channel_is_remembered_for_picker():
    tg = _bot_relay({})
    tg.remember_bot_channel(_channel(1234567890, "Testing", post=True))
    tg.remember_bot_channel(_channel(1234567890, "Testing", post=True))
    assert asyncio.run(tg.list_channels()) == [
        {"id": "-1001234567890", "title": "Testing", "username": "", "kind": "channel"}
    ]


def test_resolve_target_rejects_channel_without_post_rights():
    async def _run():
        class Resolver(FakeClient):
            async def get_entity(self, peer):
                return _channel(1234567891, "Read Only", post=False)

        tg = _bot_relay({})
        tg.client = Resolver({})  # type: ignore[assignment]
        with pytest.raises(ValueError, match="can't post"):
            await tg.resolve_target("https://t.me/c/1234567891/1")

    asyncio.run(_run())


def test_upload_connections_closed_after_each_file():
    async def _run():
        tg = TelegramRelay()
        closed = []

        class Pool:
            async def close(self):
                closed.append(True)

        async def ok(*a, **k):
            return 42

        async def boom(*a, **k):
            raise ConnectionError("dropped")

        tg._pool = Pool()  # type: ignore[assignment]
        tg._upload_and_send_file = ok  # type: ignore[method-assign]
        assert await tg.upload_and_send_file(None, None, "") == 42
        assert closed == [True] and tg._pool is None

        tg._pool = Pool()  # type: ignore[assignment]
        tg._upload_and_send_file = boom  # type: ignore[method-assign]
        with pytest.raises(ConnectionError):
            await tg.upload_and_send_file(None, None, "")
        assert closed == [True, True] and tg._pool is None

    asyncio.run(_run())
