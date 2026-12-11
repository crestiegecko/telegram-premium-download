"""Comprehensive offline unit tests for hardened MtprotoBackend and TdlibBackend features.

Covers:
1. FloodWait / FloodPremiumWait retry & resumable pagination in MtprotoBackend
   (_call_with_flood_retry, get_chat_history, get_discussion_replies, get_forum_topics,
    get_dialogs, get_messages, get_media_group).
2. Forum topic listing (`list_forum_topics`) on both MtprotoBackend and TdlibBackend.
3. Upgraded `list_chat_media` on both backends:
   - `date`, `source_label` (sanitized), and `media_group_id` population
   - `media_types` + `MediaFilter` (globs, size, text, before/after)
   - Early stop on `media_filter.after` (no unnecessary pages/messages scanned)
   - Incremental `on_page` streaming (100-item chunks + remainder flush)
   - Topic scanning by numeric ID, string name, and URL topic ID on both backends
4. Album / media group expansion (`expand_media_group`) on both backends.
"""

from __future__ import annotations

import json
import queue
import threading
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pyrogram import errors
from pyrogram.file_id import FileId, FileType

from telegram_premium_download.backends.mtproto_backend import (
    MtprotoBackend,
    _build_source_label,
    _call_with_flood_retry,
)
from telegram_premium_download.backends.tdlib_backend import TdlibBackend
from telegram_premium_download.config import Settings
from telegram_premium_download.models import MediaFilter, MediaItem
from telegram_premium_download.protocol import parse_target

# ---------------------------------------------------------------------------
# Shared Helpers & Fakes
# ---------------------------------------------------------------------------


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        api_id=123456,
        api_hash="0123456789abcdef0123456789abcdef",
        data_dir=tmp_path / "data",
        download_dir=tmp_path / "downloads",
        tdlib_log_verbosity=0,
    )


def _encode_doc_file_id(media_id: int = 1001, dc_id: int = 2) -> str:
    return FileId(
        file_type=FileType.DOCUMENT,
        dc_id=dc_id,
        media_id=media_id,
        access_hash=999999,
        file_reference=b"ref-v1",
    ).encode()


def _encode_video_file_id(media_id: int = 2001, dc_id: int = 2) -> str:
    return FileId(
        file_type=FileType.VIDEO,
        dc_id=dc_id,
        media_id=media_id,
        access_hash=888888,
        file_reference=b"ref-v1",
    ).encode()


def _make_mtproto_msg(
    msg_id: int,
    *,
    chat_id: int = -1001234567890,
    chat_username: str | None = None,
    chat_title: str | None = None,
    file_name: str = "file.bin",
    file_size: int = 10_000,
    mime_type: str = "application/octet-stream",
    media_kind: str = "document",
    caption: str = "",
    timestamp: float | None = 1_700_000_000.0,
    media_group_id: str | int | None = None,
) -> Any:
    media_obj = None
    if media_kind == "document":
        media_obj = SimpleNamespace(
            file_id=_encode_doc_file_id(msg_id),
            file_name=file_name,
            file_size=file_size,
            mime_type=mime_type,
        )
    elif media_kind == "video":
        media_obj = SimpleNamespace(
            file_id=_encode_video_file_id(msg_id),
            file_name=file_name,
            file_size=file_size,
            mime_type=mime_type or "video/mp4",
        )

    dt = datetime.fromtimestamp(timestamp, tz=UTC) if timestamp is not None else None
    return SimpleNamespace(
        id=msg_id,
        empty=False,
        chat=SimpleNamespace(id=chat_id, username=chat_username, title=chat_title),
        document=media_obj if media_kind == "document" else None,
        video=media_obj if media_kind == "video" else None,
        audio=None,
        animation=None,
        voice=None,
        video_note=None,
        photo=None,
        sticker=None,
        caption=caption,
        date=dt,
        media_group_id=media_group_id,
    )


class FakeTdjson:
    """Thread-safe fake `tdjson` module for offline TdlibBackend feature tests."""

    def __init__(self, handler: Callable[[FakeTdjson, int, dict[str, Any]], None]) -> None:
        self._handler = handler
        self._inbox: queue.Queue[bytes] = queue.Queue()
        self._next_cid = 0
        self._lock = threading.Lock()
        self.sent: list[tuple[int, dict[str, Any]]] = []

    def push(self, payload: dict[str, Any], client_id: int | None = None) -> None:
        msg = dict(payload)
        if client_id is not None and "@client_id" not in msg:
            msg["@client_id"] = client_id
        self._inbox.put(json.dumps(msg).encode("utf-8"))

    def td_create_client_id(self) -> int:
        with self._lock:
            self._next_cid += 1
            return self._next_cid

    def td_execute(self, request: bytes) -> bytes:
        _ = request
        return json.dumps({"@type": "ok"}).encode("utf-8")

    def td_send(self, client_id: int, request: bytes) -> None:
        parsed = json.loads(request.decode("utf-8"))
        self.sent.append((client_id, parsed))
        self._handler(self, client_id, parsed)

    def td_receive(self, timeout: float) -> bytes | None:
        try:
            return self._inbox.get(timeout=min(timeout, 0.05))
        except queue.Empty:
            return None


def _td_reply(td: FakeTdjson, cid: int, req: dict[str, Any], body: dict[str, Any]) -> None:
    resp = dict(body)
    if "@extra" in req:
        resp["@extra"] = req["@extra"]
    td.push(resp, client_id=cid)


def _td_auth_closed(td: FakeTdjson, cid: int) -> None:
    td.push(
        {
            "@type": "updateAuthorizationState",
            "authorization_state": {"@type": "authorizationStateClosed"},
        },
        client_id=cid,
    )


def _make_td_msg(
    api_msg_id: int,
    *,
    chat_id: int = -100999888,
    file_name: str = "file.bin",
    file_size: int = 10_000,
    media_kind: str = "document",
    caption: str = "",
    date: int = 1_700_000_000,
    media_album_id: str | int = "0",
) -> dict[str, Any]:
    td_id = api_msg_id << 20
    if media_kind == "video":
        content: dict[str, Any] = {
            "@type": "messageVideo",
            "video": {
                "@type": "video",
                "file_name": file_name,
                "mime_type": "video/mp4",
                "video": {"@type": "file", "id": api_msg_id, "size": file_size},
            },
            "caption": {"@type": "formattedText", "text": caption},
        }
    elif media_kind == "text":
        content = {
            "@type": "messageText",
            "text": {"@type": "formattedText", "text": caption or "hello"},
        }
    else:
        content = {
            "@type": "messageDocument",
            "document": {
                "@type": "document",
                "file_name": file_name,
                "mime_type": "application/octet-stream",
                "document": {"@type": "file", "id": api_msg_id, "size": file_size},
            },
            "caption": {"@type": "formattedText", "text": caption},
        }
    return {
        "@type": "message",
        "id": td_id,
        "chat_id": chat_id,
        "date": date,
        "media_album_id": media_album_id,
        "content": content,
    }


# ---------------------------------------------------------------------------
# 1. FloodWait-safe scanning & lookups in MtprotoBackend
# ---------------------------------------------------------------------------


async def test_call_with_flood_retry_handles_flood_and_exhaustion() -> None:
    sleeps: list[float] = []

    async def fake_sleep(secs: float) -> None:
        sleeps.append(secs)

    calls = 0

    async def flaky_op() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise errors.FloodWait(value=2)
        if calls == 2:
            raise errors.FloodPremiumWait(value=3)
        return "ok"

    result = await _call_with_flood_retry(flaky_op, max_retries=4, sleep_fn=fake_sleep)
    assert result == "ok"
    assert calls == 3
    assert sleeps == [2.5, 3.5]

    # Exhausting max_retries re-raises the FloodWait error.
    sleeps.clear()

    async def always_flood() -> None:
        raise errors.FloodWait(value=1)

    with pytest.raises(errors.FloodWait):
        await _call_with_flood_retry(always_flood, max_retries=2, sleep_fn=fake_sleep)
    assert sleeps == [1.5, 1.5]


async def test_mtproto_flood_wait_resumes_history_topics_dialogs_messages_and_albums(
    tmp_path: Path,
) -> None:
    sleeps: list[float] = []

    async def fake_sleep(secs: float) -> None:
        sleeps.append(secs)

    history_msgs = [
        _make_mtproto_msg(105, file_name="a.mp4", media_kind="video", timestamp=1700000500),
        _make_mtproto_msg(104, file_name="b.mp4", media_kind="video", timestamp=1700000400),
        _make_mtproto_msg(103, file_name="c.mp4", media_kind="video", timestamp=1700000300),
        _make_mtproto_msg(102, file_name="d.mp4", media_kind="video", timestamp=1700000200),
    ]
    history_offsets: list[int | None] = []
    history_flooded = False
    dialogs_flooded = False
    topics_flooded = False
    replies_flooded = False
    get_msg_flooded = False
    album_flooded = False

    class _FakeClient:
        is_connected = True

        async def resolve_peer(self, chat_id: int) -> None:
            raise errors.PeerIdInvalid()

        async def get_dialogs(self) -> AsyncIterator[Any]:
            nonlocal dialogs_flooded
            yield SimpleNamespace(chat=SimpleNamespace(id=-1001))
            if not dialogs_flooded:
                dialogs_flooded = True
                raise errors.FloodWait(value=1)
            yield SimpleNamespace(chat=SimpleNamespace(id=-1001234567890))

        async def get_chat_history(
            self,
            chat_id: Any,
            offset_id: int | None = None,
            limit: int = 0,
        ) -> AsyncIterator[Any]:
            nonlocal history_flooded
            _ = (chat_id, limit)
            history_offsets.append(offset_id)
            for msg in history_msgs:
                if offset_id is not None and msg.id >= offset_id:
                    continue
                if msg.id == 103 and not history_flooded:
                    history_flooded = True
                    raise errors.FloodWait(value=2)
                yield msg

        async def get_forum_topics(self, chat_id: Any) -> AsyncIterator[Any]:
            nonlocal topics_flooded
            _ = chat_id
            yield SimpleNamespace(
                id=10, name="General", unread_count=0, is_closed=False, is_pinned=True
            )
            if not topics_flooded:
                topics_flooded = True
                raise errors.FloodPremiumWait(value=1)
            yield SimpleNamespace(
                id=42, name="4K Movies", unread_count=3, is_closed=False, is_pinned=False
            )

        async def get_discussion_replies(self, chat_id: Any, message_id: int) -> AsyncIterator[Any]:
            nonlocal replies_flooded
            _ = (chat_id, message_id)
            yield _make_mtproto_msg(205, file_name="t1.mkv", timestamp=1700000200)
            if not replies_flooded:
                replies_flooded = True
                raise errors.FloodWait(value=1)
            yield _make_mtproto_msg(204, file_name="t2.mkv", timestamp=1700000100)

        async def get_messages(self, chat_id: Any, message_ids: int) -> Any:
            nonlocal get_msg_flooded
            _ = chat_id
            if not get_msg_flooded:
                get_msg_flooded = True
                raise errors.FloodWait(value=1)
            return _make_mtproto_msg(message_ids, file_name="single.bin")

        async def get_media_group(self, chat_id: Any, message_id: int) -> list[Any]:
            nonlocal album_flooded
            _ = chat_id
            if not album_flooded:
                album_flooded = True
                raise errors.FloodPremiumWait(value=2)
            return [
                _make_mtproto_msg(message_id + 1, file_name="p2.jpg"),
                _make_mtproto_msg(message_id, file_name="p1.jpg"),
            ]

    backend = MtprotoBackend(_make_settings(tmp_path), sleep_fn=fake_sleep)
    backend._client = _FakeClient()  # type: ignore[assignment]
    backend._authorized = True

    # 1. History scan with peer warm-up (get_dialogs FloodWait) + mid-scan FloodWait resume via offset_id
    items = await backend.list_chat_media(-1001234567890)
    assert [it.message_id for it in items] == [105, 104, 103, 102]
    assert history_offsets == [None, 104]  # resumed cleanly from last yielded msg_id

    # 2. Forum topics scan with FloodPremiumWait
    topics = await backend.list_forum_topics(-1001234567890)
    assert [(t.id, t.name, t.is_pinned) for t in topics] == [
        (10, "General", True),
        (42, "4K Movies", False),
    ]

    # 3. Topic discussion replies with FloodWait
    topic_items = await backend.list_chat_media("@my_channel", topic="4K Movies")
    assert [it.message_id for it in topic_items] == [205, 204]
    assert all(it.source_label == "my_channel/4K_Movies" for it in topic_items)

    # 4. get_messages with FloodWait
    resolved = await backend._resolve_message(parse_target("@my_channel:55"))
    assert resolved.id == 55

    # 5. get_media_group with FloodPremiumWait
    album_targets = await backend.expand_media_group(parse_target("https://t.me/my_channel/300"))
    assert [t.message_id for t in album_targets] == [300, 301]

    # All 6 injected flood waits slept wait + 0.5s
    assert sleeps == [1.5, 2.5, 1.5, 1.5, 1.5, 2.5]


# ---------------------------------------------------------------------------
# 2. Forum topic listing on both backends
# ---------------------------------------------------------------------------


async def test_mtproto_list_forum_topics_sorting_and_normalization(tmp_path: Path) -> None:
    seen_peers: list[Any] = []

    class _FakeClient:
        is_connected = True

        async def get_forum_topics(self, peer: Any) -> AsyncIterator[Any]:
            seen_peers.append(peer)
            yield SimpleNamespace(
                id=5, name="Archive", unread_count=0, is_closed=True, is_pinned=False
            )
            yield SimpleNamespace(
                id=99, name="Releases", unread_count=12, is_closed=False, is_pinned=False
            )
            yield SimpleNamespace(
                id=1, name="General", unread_count=2, is_closed=False, is_pinned=True
            )
            yield SimpleNamespace(
                id=40, name="Pinned News", unread_count=1, is_closed=False, is_pinned=True
            )
            yield SimpleNamespace(
                id=77,
                name="Deleted",
                unread_count=0,
                is_closed=False,
                is_pinned=False,
                is_deleted=True,
            )

    backend = MtprotoBackend(_make_settings(tmp_path))
    backend._client = _FakeClient()  # type: ignore[assignment]
    backend._authorized = True

    topics = await backend.list_forum_topics("https://t.me/c/987654/42")
    assert seen_peers == [-100987654]
    # Pinned first (newest/highest ID first), then unpinned (newest/highest ID first); deleted skipped
    assert [(t.id, t.name, t.is_pinned, t.is_closed, t.unread_count) for t in topics] == [
        (40, "Pinned News", True, False, 1),
        (1, "General", True, False, 2),
        (99, "Releases", False, False, 12),
        (5, "Archive", False, True, 0),
    ]


async def test_tdlib_list_forum_topics_multipage_and_sorting(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    calls: list[dict[str, Any]] = []

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _td_reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "searchPublicChat":
            assert req["username"] == "forum_group"
            _td_reply(td, cid, req, {"@type": "chat", "id": -100555111})
        elif t == "getForumTopics":
            calls.append(req)
            assert req["chat_id"] == -100555111
            assert req["query"] == ""
            assert req["limit"] == 100
            if req["offset_date"] == 0:
                _td_reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "forumTopics",
                        "topics": [
                            {
                                "@type": "forumTopic",
                                "info": {
                                    "@type": "forumTopicInfo",
                                    "message_thread_id": 15 << 20,
                                    "name": "Movies",
                                    "is_closed": False,
                                },
                                "is_pinned": False,
                                "unread_count": 4,
                            },
                            {
                                "@type": "forumTopic",
                                "info": {
                                    "@type": "forumTopicInfo",
                                    "forum_topic_id": 1,
                                    "name": "General",
                                    "is_closed": False,
                                },
                                "is_pinned": True,
                                "unread_count": 0,
                            },
                        ],
                        "next_offset_date": 1700000100,
                        "next_offset_message_id": 500 << 20,
                        "next_offset_message_thread_id": 15 << 20,
                    },
                )
            else:
                _td_reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "forumTopics",
                        "topics": [
                            {
                                "@type": "forumTopic",
                                "info": {
                                    "@type": "forumTopicInfo",
                                    "forum_topic_id": 88,
                                    "name": "4K Releases",
                                    "is_closed": True,
                                },
                                "is_pinned": False,
                                "unread_count": 7,
                            },
                        ],
                        "next_offset_date": 0,
                        "next_offset_message_id": 0,
                        "next_offset_message_thread_id": 0,
                    },
                )
        elif t == "close":
            _td_reply(td, cid, req, {"@type": "ok"})
            _td_auth_closed(td, cid)

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        topics = await backend.list_forum_topics("@forum_group")

    assert len(calls) == 2
    assert [(t.id, t.name, t.is_pinned, t.is_closed, t.unread_count) for t in topics] == [
        (1, "General", True, False, 0),
        (88, "4K Releases", False, True, 7),
        (15, "Movies", False, False, 4),
    ]


# ---------------------------------------------------------------------------
# 3. Upgraded list_chat_media: metadata, filtering, early stop, on_page, topics
# ---------------------------------------------------------------------------


def test_source_label_sanitization() -> None:
    assert _build_source_label("saved") == "saved"
    assert _build_source_label("my_channel") == "my_channel"
    assert _build_source_label("my_channel", "4K Movies") == "my_channel/4K_Movies"
    assert _build_source_label("chan/bad:name", 'Topic*?<>|"\\Name') == "chanbadname/TopicName"
    # Only a single '/' separating chat and topic
    label = _build_source_label("a/b/c", "x\\y:z")
    assert label.count("/") == 1
    for bad in r'\:*?"<>|':
        assert bad not in label


async def test_mtproto_list_chat_media_filters_early_stop_and_on_page(tmp_path: Path) -> None:
    # Build 230 messages descending from ID 500 -> 271 (timestamps 2000 -> 1771).
    # Add 50 older messages below `after=1750` that MUST NOT be scanned due to early stop!
    yielded_ids: list[int] = []
    all_msgs = [
        _make_mtproto_msg(
            500 - i,
            file_name=f"episode_{i:03d}.mp4" if i % 2 == 0 else f"sample_{i:03d}.jpg",
            file_size=20_000_000 if i % 2 == 0 else 50_000,
            media_kind="video" if i % 2 == 0 else "document",
            caption="4K HDR release" if i % 2 == 0 else "preview",
            timestamp=2000.0 - i,
            media_group_id="9990001" if i < 2 else None,
        )
        for i in range(260)  # i=0..259 -> ts 2000..1741
    ]

    class _FakeClient:
        is_connected = True

        async def get_chat_history(self, peer: Any, **kwargs: Any) -> AsyncIterator[Any]:
            _ = (peer, kwargs)
            for msg in all_msgs:
                yielded_ids.append(msg.id)
                yield msg

    backend = MtprotoBackend(_make_settings(tmp_path))
    backend._client = _FakeClient()  # type: ignore[assignment]
    backend._authorized = True

    # Filter: video *.mp4, exclude *000*, min_size=1MB, match_text="hdr", after=1770.0
    # i=0..230 have ts >= 1770.0; even i are 0,2,4,...,230 (116 videos), minus i=0 (episode_000.mp4) = 115 items!
    media_filter = MediaFilter(
        include_globs=["*.mp4"],
        exclude_globs=["*000*"],
        min_size=1_000_000,
        match_text="hdr",
        after=1770.0,
    )
    pages: list[list[MediaItem]] = []
    items = await backend.list_chat_media(
        "@my_channel",
        media_types={"video"},
        media_filter=media_filter,
        on_page=pages.append,
    )

    assert len(items) == 115
    # Buffered 100 items + 15 remainder = 2 flushes
    assert [len(p) for p in pages] == [100, 15]
    assert [it.message_id for p in pages for it in p] == [it.message_id for it in items]

    # Early stop broke on the FIRST message with ts < 1770.0 (i=231, msg_id=269),
    # skipping remaining 28 older messages completely!
    assert yielded_ids[-1] == 500 - 231
    assert len(yielded_ids) == 232

    # Metadata checks
    first = items[0]  # i=2, msg_id=498
    assert first.message_id == 498
    assert first.date == 1998.0
    assert first.source_label == "my_channel"
    assert first.media_group_id is None

    # Also verify media_group_id & saved source_label on unfiltered Saved Messages
    saved_items = await backend.list_chat_media("saved", limit=2)
    assert len(saved_items) == 2
    assert saved_items[0].source_label == "saved"
    assert saved_items[0].media_group_id == "9990001"
    assert saved_items[0].date == 2000.0


async def test_tdlib_list_chat_media_topic_filters_early_stop_and_on_page(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    # Build 2 pages of 100 messages + 1 older page below `after` that must NEVER be requested!
    page1_msgs = [
        _make_td_msg(
            300 - i,
            chat_id=-100777,
            file_name=f"movie_{i:03d}.mkv",
            file_size=50_000_000,
            media_kind="video",
            caption="4K release",
            date=3000 - i,
            media_album_id="55512345" if i == 0 else "0",
        )
        for i in range(100)  # id 300..201, date 3000..2901
    ]
    page2_msgs = [
        _make_td_msg(
            200 - i,
            chat_id=-100777,
            file_name=f"movie_{100 + i:03d}.mkv" if i < 20 else f"old_{i}.mkv",
            file_size=50_000_000,
            media_kind="video",
            caption="4K release",
            date=2900 - i if i < 20 else 1000 - i,  # drops below after=2800 at i=20!
        )
        for i in range(40)
    ]
    thread_requests: list[dict[str, Any]] = []

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _td_reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "searchPublicChat":
            assert req["username"] == "cinema_hub"
            _td_reply(td, cid, req, {"@type": "chat", "id": -100777})
        elif t == "getForumTopics":
            _td_reply(
                td,
                cid,
                req,
                {
                    "@type": "forumTopics",
                    "topics": [
                        {
                            "@type": "forumTopic",
                            "info": {
                                "@type": "forumTopicInfo",
                                "forum_topic_id": 42,
                                "name": "4K Movies",
                                "is_closed": False,
                            },
                            "is_pinned": True,
                            "unread_count": 0,
                        }
                    ],
                },
            )
        elif t == "getMessageThreadHistory":
            thread_requests.append(req)
            assert req["chat_id"] == -100777
            assert req["message_id"] == 42 << 20
            if req["from_message_id"] == 0:
                _td_reply(td, cid, req, {"@type": "messages", "messages": page1_msgs})
            elif req["from_message_id"] == 201 << 20:
                _td_reply(td, cid, req, {"@type": "messages", "messages": page2_msgs})
            else:
                pytest.fail(f"Unexpected third page request after early stop: {req}")
        elif t == "close":
            _td_reply(td, cid, req, {"@type": "ok"})
            _td_auth_closed(td, cid)

    fake_td = FakeTdjson(handler)
    pages: list[list[MediaItem]] = []
    media_filter = MediaFilter(
        include_globs=["*.mkv"],
        min_size=10_000_000,
        after=2800.0,
    )

    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        items = await backend.list_chat_media(
            "@cinema_hub",
            topic="4K Movies",
            media_types={"video"},
            media_filter=media_filter,
            on_page=pages.append,
        )

    assert len(thread_requests) == 2
    assert len(items) == 120
    assert [len(p) for p in pages] == [100, 20]
    assert items[0].date == 3000.0
    assert items[0].source_label == "cinema_hub/4K_Movies"
    assert items[0].media_group_id == "55512345"
    assert items[1].media_group_id is None
    assert items[-1].message_id == 181  # stopped right before old_20 (date=980 < 2800)


async def test_tdlib_list_chat_media_numeric_topic_raw_fallback(tmp_path: Path) -> None:
    """Numeric topic uses getMessageThreadHistory directly without calling getForumTopics."""
    settings = _make_settings(tmp_path)
    seen_thread_ids: list[int] = []

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _td_reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getForumTopics":
            pytest.fail("getForumTopics should not be called for numeric topic ID")
        elif t == "getMessageThreadHistory":
            seen_thread_ids.append(req["message_id"])
            if req["message_id"] == 77 << 20:
                _td_reply(
                    td, cid, req, {"@type": "error", "code": 400, "message": "Thread not found"}
                )
            elif req["from_message_id"] == 0:
                _td_reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "messages",
                        "messages": [_make_td_msg(501, chat_id=-100123, file_name="doc.pdf")],
                    },
                )
            else:
                _td_reply(td, cid, req, {"@type": "messages", "messages": []})
        elif t == "close":
            _td_reply(td, cid, req, {"@type": "ok"})
            _td_auth_closed(td, cid)

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        items = await backend.list_chat_media("https://t.me/c/123/77")

    assert seen_thread_ids[:2] == [77 << 20, 77]
    assert len(items) == 1
    assert items[0].message_id == 501
    assert items[0].source_label == "-100123/topic_77"


# ---------------------------------------------------------------------------
# 4. Album / Media Group Expansion on both backends
# ---------------------------------------------------------------------------


async def test_mtproto_expand_media_group_and_non_album_fallback(tmp_path: Path) -> None:
    class _FakeClient:
        is_connected = True

        async def get_media_group(self, chat_id: Any, message_id: int) -> list[Any]:
            _ = chat_id
            if message_id == 50:
                # Out-of-order group returned -> must be sorted ascending
                return [
                    SimpleNamespace(id=52, empty=False),
                    SimpleNamespace(id=50, empty=False),
                    SimpleNamespace(id=51, empty=False),
                ]
            if message_id == 80:
                raise ValueError("The message doesn't belong to any media group")
            return [SimpleNamespace(id=message_id, empty=False)]

    backend = MtprotoBackend(_make_settings(tmp_path))
    backend._client = _FakeClient()  # type: ignore[assignment]
    backend._authorized = True

    # Multi-item public link album
    t_pub = parse_target("https://t.me/photo_chan/50")
    expanded = await backend.expand_media_group(t_pub)
    assert [(t.message_id, t.kind, t.raw) for t in expanded] == [
        (50, "public_link", "https://t.me/photo_chan/50"),
        (51, "public_link", "https://t.me/photo_chan/51"),
        (52, "public_link", "https://t.me/photo_chan/52"),
    ]

    # Private link album
    t_priv = parse_target("https://t.me/c/987654/50")
    expanded_priv = await backend.expand_media_group(t_priv)
    assert [(t.message_id, t.kind, t.raw) for t in expanded_priv] == [
        (50, "private_link", "https://t.me/c/987654/50"),
        (51, "private_link", "https://t.me/c/987654/51"),
        (52, "private_link", "https://t.me/c/987654/52"),
    ]

    # Non-album message (ValueError) -> falls back to [target]
    t_single = parse_target("me:80")
    assert await backend.expand_media_group(t_single) == [t_single]

    # Single-element list -> falls back to [target]
    t_one = parse_target("me:90")
    assert await backend.expand_media_group(t_one) == [t_one]


async def test_tdlib_expand_media_group_and_non_album_fallback(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    history_calls: list[dict[str, Any]] = []

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _td_reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMessageLinkInfo":
            url = req["url"]
            if url.endswith("/102"):
                _td_reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "messageLinkInfo",
                        "chat_id": -100444,
                        "message": _make_td_msg(102, chat_id=-100444, media_album_id="777888999"),
                    },
                )
            else:
                _td_reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "messageLinkInfo",
                        "chat_id": -100444,
                        "message": _make_td_msg(200, chat_id=-100444, media_album_id="0"),
                    },
                )
        elif t == "getChatHistory":
            history_calls.append(req)
            assert req["chat_id"] == -100444
            assert req["from_message_id"] == 102 << 20
            assert req["offset"] == -10
            assert req["limit"] == 20
            _td_reply(
                td,
                cid,
                req,
                {
                    "@type": "messages",
                    "messages": [
                        _make_td_msg(105, chat_id=-100444, media_album_id="0"),
                        _make_td_msg(104, chat_id=-100444, media_album_id="111111"),
                        _make_td_msg(103, chat_id=-100444, media_album_id="777888999"),
                        _make_td_msg(101, chat_id=-100444, media_album_id="777888999"),
                        _make_td_msg(100, chat_id=-100444, media_album_id="0"),
                    ],
                },
            )
        elif t == "close":
            _td_reply(td, cid, req, {"@type": "ok"})
            _td_auth_closed(td, cid)

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        # Album message -> expands to 101, 102, 103 (ignoring 100, 104, 105)
        t_album = parse_target("https://t.me/albums_chan/102")
        expanded = await backend.expand_media_group(t_album)
        assert [(t.message_id, t.kind, t.raw) for t in expanded] == [
            (101, "public_link", "https://t.me/albums_chan/101"),
            (102, "public_link", "https://t.me/albums_chan/102"),
            (103, "public_link", "https://t.me/albums_chan/103"),
        ]

        # Non-album message (media_album_id == "0") -> returns [target] without calling getChatHistory
        t_single = parse_target("https://t.me/albums_chan/200")
        assert await backend.expand_media_group(t_single) == [t_single]

    assert len(history_calls) == 1
