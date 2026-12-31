"""Comprehensive unit and ABI smoke tests for TdlibBackend."""

from __future__ import annotations

import errno
import json
import os
import queue
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import telegram_premium_download.backends.tdlib_backend as tdlib_mod
from telegram_premium_download import __version__
from telegram_premium_download.backends.tdlib_backend import (
    TdlibBackend,
    TdlibError,
    _materialize_output_file,
)
from telegram_premium_download.config import Settings
from telegram_premium_download.models import ProgressEvent
from telegram_premium_download.protocol import DownloaderBackend, parse_target


class FakeTdjson:
    """Thread-safe fake `tdjson` module enforcing the real UTF-8 `bytes` C ABI."""

    def __init__(
        self,
        handler: Callable[[FakeTdjson, int, dict[str, Any]], None],
        *,
        on_create_client: Callable[[FakeTdjson, int], None] | None = None,
    ) -> None:
        self._handler = handler
        self._on_create_client = on_create_client
        self._inbox: queue.Queue[bytes] = queue.Queue()
        self._next_cid = 0
        self._lock = threading.Lock()
        self.created_clients: list[int] = []
        self.executed: list[dict[str, Any]] = []
        self.sent: list[tuple[int, dict[str, Any]]] = []

    def push(self, payload: dict[str, Any], client_id: int | None = None) -> None:
        msg = dict(payload)
        if client_id is not None and "@client_id" not in msg:
            msg["@client_id"] = client_id
        self._inbox.put(json.dumps(msg).encode("utf-8"))

    def td_create_client_id(self) -> int:
        with self._lock:
            self._next_cid += 1
            cid = self._next_cid
            self.created_clients.append(cid)
        if self._on_create_client is not None:
            self._on_create_client(self, cid)
        return cid

    def td_execute(self, request: bytes) -> bytes | None:
        assert isinstance(request, bytes), f"td_execute requires bytes, got {type(request)}"
        parsed = json.loads(request.decode("utf-8"))
        self.executed.append(parsed)
        req_type = parsed.get("@type")
        if req_type == "setLogVerbosityLevel":
            return json.dumps({"@type": "ok"}).encode("utf-8")
        if req_type == "getOption" and parsed.get("name") == "version":
            return json.dumps({"@type": "optionValueString", "value": "1.8.71"}).encode("utf-8")
        return json.dumps({"@type": "ok"}).encode("utf-8")

    def td_send(self, client_id: int, request: bytes) -> None:
        assert isinstance(client_id, int), f"client_id must be int, got {type(client_id)}"
        assert isinstance(request, bytes), f"td_send requires bytes, got {type(request)}"
        parsed = json.loads(request.decode("utf-8"))
        self.sent.append((client_id, parsed))
        self._handler(self, client_id, parsed)

    def td_receive(self, timeout: float) -> bytes | None:
        try:
            return self._inbox.get(timeout=min(timeout, 0.05))
        except queue.Empty:
            return None


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "api_id": 123456,
        "api_hash": "0123456789abcdef0123456789abcdef",
        "data_dir": tmp_path / "data",
        "download_dir": tmp_path / "downloads",
        "tdlib_log_verbosity": 0,
        "tdlib_auto_restart_premium": True,
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def _reply(td: FakeTdjson, cid: int, req: dict[str, Any], body: dict[str, Any]) -> None:
    resp = dict(body)
    if "@extra" in req:
        resp["@extra"] = req["@extra"]
    td.push(resp, client_id=cid)


def _auth_update(td: FakeTdjson, cid: int, state: dict[str, Any]) -> None:
    td.push(
        {"@type": "updateAuthorizationState", "authorization_state": state},
        client_id=cid,
    )


def _make_user(*, user_id: int = 777, is_premium: bool = False) -> dict[str, Any]:
    return {
        "@type": "user",
        "id": user_id,
        "first_name": "Ada",
        "last_name": "Lovelace",
        "usernames": {
            "@type": "usernames",
            "active_usernames": ["ada_l"],
            "editable_username": "ada_l",
        },
        "is_premium": is_premium,
    }


def _make_document_message(
    *,
    td_msg_id: int,
    chat_id: int = 777,
    file_id: int = 101,
    file_name: str = "sample.bin",
    file_size: int = 1024,
    completed: bool = False,
    local_path: str = "",
    caption: str = "",
) -> dict[str, Any]:
    return {
        "@type": "message",
        "id": td_msg_id,
        "chat_id": chat_id,
        "content": {
            "@type": "messageDocument",
            "document": {
                "@type": "document",
                "file_name": file_name,
                "mime_type": "application/octet-stream",
                "document": {
                    "@type": "file",
                    "id": file_id,
                    "size": file_size,
                    "expected_size": file_size,
                    "local": {
                        "@type": "localFile",
                        "path": local_path,
                        "is_downloading_active": False,
                        "is_downloading_completed": completed,
                        "downloaded_size": file_size if completed else 0,
                    },
                },
            },
            "caption": {"@type": "formattedText", "text": caption},
        },
    }


# ---------------------------------------------------------------------------
# 1. Real tdjson ABI / version smoke tests
# ---------------------------------------------------------------------------


def test_real_tdjson_version_smoke() -> None:
    """Bundled libtdjson must be >= 1.8.70 and accept/return UTF-8 bytes."""
    import tdjson  # type: ignore[import-untyped]

    raw = tdjson.td_execute(b'{"@type":"getOption","name":"version"}')
    assert isinstance(raw, bytes)
    payload = json.loads(raw.decode("utf-8"))
    assert payload["@type"] == "optionValueString"

    version_str = payload["value"]
    version_tuple = tuple(int(part) for part in version_str.split(".")[:3])
    assert version_tuple >= (1, 8, 70), f"Expected TDLib >= 1.8.70, got {version_str}"


async def test_real_tdjson_backend_start_and_close(tmp_path: Path) -> None:
    """TdlibBackend satisfies DownloaderBackend protocol and cleanly starts/stops real tdjson."""
    settings = _make_settings(tmp_path)
    backend = TdlibBackend(settings)
    assert isinstance(backend, DownloaderBackend)
    assert backend.name == "tdlib"

    await backend.start()
    try:
        opt = await backend._request({"@type": "getOption", "name": "version"})
        assert opt["@type"] == "optionValueString"
        ver = tuple(int(p) for p in opt["value"].split(".")[:3])
        assert ver >= (1, 8, 70)
    finally:
        await backend.close()

    assert backend._receiver_thread is None
    assert backend._client_id is None


# ---------------------------------------------------------------------------
# 2. Interactive Auth: Phone + Code + 2FA Password (Free Account)
# ---------------------------------------------------------------------------


async def test_authorize_phone_code_2fa_free_account(tmp_path: Path) -> None:
    """Full phone -> code -> 2FA password login flow on a non-Premium account (no restart)."""
    settings = _make_settings(tmp_path)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateWaitTdlibParameters"})
        elif t == "setTdlibParameters":
            assert req["api_id"] == 123456
            assert req["api_hash"] == "0123456789abcdef0123456789abcdef"
            assert req["use_file_database"] is True
            assert req["use_chat_info_database"] is True
            assert req["use_message_database"] is True
            assert req["system_language_code"] == "en"
            assert req["device_model"] == "MacBook Apple Silicon"
            assert req["application_version"] == __version__
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateWaitPhoneNumber"})
        elif t == "setAuthenticationPhoneNumber":
            assert req["phone_number"] == "+15550001234"
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateWaitCode"})
        elif t == "checkAuthenticationCode":
            assert req["code"] == "54321"
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(
                td,
                cid,
                {"@type": "authorizationStateWaitPassword", "password_hint": "my-pet"},
            )
        elif t == "checkAuthenticationPassword":
            assert req["password"] == "s3cr3t!"
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=False))
        elif t == "getOption" and req.get("name") == "version":
            _reply(td, cid, req, {"@type": "optionValueString", "value": "1.8.71"})
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    prompts_seen: list[str] = []

    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        status = await backend.authorize(
            prompt_phone=lambda p: prompts_seen.append(p) or "+15550001234",
            prompt_code=lambda p: prompts_seen.append(p) or "54321",
            prompt_password=lambda p: prompts_seen.append(p) or "s3cr3t!",
        )

    assert status.backend == "tdlib"
    assert status.authorized is True
    assert status.user_id == 777
    assert status.username == "ada_l"
    assert status.full_name == "Ada Lovelace"
    assert status.is_premium is False
    assert status.engine_version == "1.8.71"
    assert status.extra == {
        "download_sessions": 2,
        "window_mib": 2,
        "restarted_for_premium": False,
    }
    assert any("my-pet" in p for p in prompts_seen)
    assert fake_td.created_clients == [1]
    assert any(cmd["@type"] == "setLogVerbosityLevel" for cmd in fake_td.executed)


# ---------------------------------------------------------------------------
# 3. Interactive Auth: QR Code Flow (with token refresh)
# ---------------------------------------------------------------------------


async def test_authorize_qr_code_flow(tmp_path: Path) -> None:
    """QR login sends requestQrCodeAuthentication and invokes on_qr_link for each token."""
    settings = _make_settings(tmp_path)
    qr_links: list[str] = []

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateWaitTdlibParameters"})
        elif t == "setTdlibParameters":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateWaitPhoneNumber"})
        elif t == "requestQrCodeAuthentication":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(
                td,
                cid,
                {
                    "@type": "authorizationStateWaitOtherDeviceConfirmation",
                    "link": "tg://login?token=abc123",
                },
            )
            _auth_update(
                td,
                cid,
                {
                    "@type": "authorizationStateWaitOtherDeviceConfirmation",
                    "link": "tg://login?token=def456",
                },
            )
            _auth_update(td, cid, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=False))
        elif t == "getOption" and req.get("name") == "version":
            _reply(td, cid, req, {"@type": "optionValueString", "value": "1.8.71"})
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        status = await backend.authorize(use_qr=True, on_qr_link=qr_links.append)

    assert status.authorized is True
    assert qr_links == ["tg://login?token=abc123", "tg://login?token=def456"]


# ---------------------------------------------------------------------------
# 4. Critical Gotcha #1: Automatic Post-Login Premium Restart
# ---------------------------------------------------------------------------


async def test_authorize_premium_auto_restart_on_fresh_login(tmp_path: Path) -> None:
    """Fresh Premium login must close client 1, spawn client 2, and flag restarted_for_premium."""
    settings = _make_settings(tmp_path, tdlib_auto_restart_premium=True)
    cached_src = tmp_path / "td_cached_file.bin"
    payload_bytes = b"P" * (256 * 1024)
    cached_src.write_bytes(payload_bytes)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateWaitTdlibParameters"})
        elif t == "setTdlibParameters":
            _reply(td, cid, req, {"@type": "ok"})
            if cid == 1:
                # First client goes through interactive login
                _auth_update(td, cid, {"@type": "authorizationStateWaitPhoneNumber"})
            else:
                # Restarted client loads persisted Premium DB straight into Ready
                _auth_update(td, cid, {"@type": "authorizationStateReady"})
        elif t == "requestQrCodeAuthentication":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(
                td,
                cid,
                {
                    "@type": "authorizationStateWaitOtherDeviceConfirmation",
                    "link": "tg://login?token=prem",
                },
            )
            _auth_update(td, cid, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "getOption" and req.get("name") == "version":
            _reply(td, cid, req, {"@type": "optionValueString", "value": "1.8.71"})
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosing"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})
        elif t == "getMessageLinkInfo":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -1001,
                    "message": _make_document_message(
                        td_msg_id=10 << 20,
                        chat_id=-1001,
                        file_id=505,
                        file_name="premium.bin",
                        file_size=len(payload_bytes),
                        completed=True,
                        local_path=str(cached_src),
                    ),
                },
            )
        elif t == "downloadFile":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 505,
                    "size": len(payload_bytes),
                    "local": {
                        "@type": "localFile",
                        "path": str(cached_src),
                        "is_downloading_active": False,
                        "is_downloading_completed": True,
                        "downloaded_size": len(payload_bytes),
                    },
                },
            )

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        status = await backend.authorize(use_qr=True, on_qr_link=lambda _: None)
        assert status.is_premium is True
        assert status.extra["download_sessions"] == 8
        assert status.extra["window_mib"] == 16
        assert status.extra["restarted_for_premium"] is True
        assert fake_td.created_clients == [1, 2]

        # Download should run on restarted client 2 and report restarted_for_premium=True
        result = await backend.download(
            parse_target("https://t.me/testchan/10"),
            tmp_path / "out",
        )
        assert result.restarted_for_premium is True
        assert result.is_premium is True
        assert result.connections == 8
        assert result.file_path.read_bytes() == payload_bytes

    close_cids = [cid for cid, req in fake_td.sent if req["@type"] == "close"]
    assert close_cids == [1, 2]
    dl_cids = [cid for cid, req in fake_td.sent if req["@type"] == "downloadFile"]
    assert dl_cids == [2]


async def test_authorize_premium_no_restart_when_disabled_or_already_logged_in(
    tmp_path: Path,
) -> None:
    """No restart when tdlib_auto_restart_premium=False or when session was already Ready."""

    def make_handler(*, fresh_login: bool) -> Callable[[FakeTdjson, int, dict[str, Any]], None]:
        def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
            t = req["@type"]
            if t == "getAuthorizationState":
                _reply(td, cid, req, {"@type": "authorizationStateWaitTdlibParameters"})
            elif t == "setTdlibParameters":
                _reply(td, cid, req, {"@type": "ok"})
                if fresh_login:
                    _auth_update(td, cid, {"@type": "authorizationStateWaitPhoneNumber"})
                else:
                    _auth_update(td, cid, {"@type": "authorizationStateReady"})
            elif t == "requestQrCodeAuthentication":
                _reply(td, cid, req, {"@type": "ok"})
                _auth_update(td, cid, {"@type": "authorizationStateReady"})
            elif t == "getMe":
                _reply(td, cid, req, _make_user(is_premium=True))
            elif t == "getOption" and req.get("name") == "version":
                _reply(td, cid, req, {"@type": "optionValueString", "value": "1.8.71"})
            elif t == "close":
                _reply(td, cid, req, {"@type": "ok"})
                _auth_update(td, cid, {"@type": "authorizationStateClosed"})

        return handler

    # Case A: tdlib_auto_restart_premium=False on fresh login
    fake_a = FakeTdjson(make_handler(fresh_login=True))
    settings_a = _make_settings(tmp_path / "a", tdlib_auto_restart_premium=False)
    async with TdlibBackend(settings_a, tdjson_module=fake_a) as backend_a:
        status_a = await backend_a.authorize(use_qr=True)
    assert status_a.is_premium is True
    assert status_a.extra["restarted_for_premium"] is False
    assert fake_a.created_clients == [1]

    # Case B: Already logged in (WaitTdlibParameters -> Ready directly)
    fake_b = FakeTdjson(make_handler(fresh_login=False))
    settings_b = _make_settings(tmp_path / "b", tdlib_auto_restart_premium=True)
    async with TdlibBackend(settings_b, tdjson_module=fake_b) as backend_b:
        status_b = await backend_b.authorize()
    assert status_b.is_premium is True
    assert status_b.extra["restarted_for_premium"] is False
    assert fake_b.created_clients == [1]


# ---------------------------------------------------------------------------
# 5. list_saved_media & TDLib >> 20 ID Mapping
# ---------------------------------------------------------------------------


async def test_list_saved_media_id_mapping_and_media_types(tmp_path: Path) -> None:
    """list_saved_media maps td_msg_id >> 20, skips text messages, and extracts all media types."""
    settings = _make_settings(tmp_path)

    messages = [
        {
            "@type": "message",
            "id": 99 << 20,
            "chat_id": 777,
            "content": {"@type": "messageText", "text": {"@type": "formattedText", "text": "hi"}},
        },
        _make_document_message(
            td_msg_id=42 << 20,
            chat_id=777,
            file_id=11,
            file_name="archive.tar.zst",
            file_size=50_000_000,
            caption="benchmark file",
        ),
        {
            "@type": "message",
            "id": 41 << 20,
            "chat_id": 777,
            "content": {
                "@type": "messageVideo",
                "video": {
                    "@type": "video",
                    "file_name": "clip.mp4",
                    "mime_type": "video/mp4",
                    "video": {"@type": "file", "id": 12, "size": 123_456_789},
                },
                "caption": {"@type": "formattedText", "text": "4k video"},
            },
        },
        {
            "@type": "message",
            "id": 40 << 20,
            "chat_id": 777,
            "content": {
                "@type": "messagePhoto",
                "photo": {
                    "@type": "photo",
                    "sizes": [
                        {
                            "width": 320,
                            "height": 240,
                            "photo": {"@type": "file", "id": 13, "size": 5000},
                        },
                        {
                            "width": 1920,
                            "height": 1080,
                            "photo": {"@type": "file", "id": 14, "size": 250000},
                        },
                    ],
                },
                "caption": {"@type": "formattedText", "text": ""},
            },
        },
    ]

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(user_id=777, is_premium=True))
        elif t == "createPrivateChat":
            assert req["user_id"] == 777
            _reply(td, cid, req, {"@type": "chat", "id": 777})
        elif t == "getChatHistory":
            if req["from_message_id"] == 0:
                _reply(td, cid, req, {"@type": "messages", "messages": messages})
            else:
                _reply(td, cid, req, {"@type": "messages", "messages": []})
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        items = await backend.list_saved_media(limit=20)

    assert len(items) == 3
    assert items[0].message_id == 42
    assert items[0].link_hint == "me:42"
    assert items[0].file_name == "archive.tar.zst"
    assert items[0].file_size == 50_000_000
    assert items[0].media_type == "document"
    assert items[0].caption == "benchmark file"

    assert items[1].message_id == 41
    assert items[1].link_hint == "me:41"
    assert items[1].file_name == "clip.mp4"
    assert items[1].media_type == "video"

    assert items[2].message_id == 40
    assert items[2].link_hint == "me:40"
    assert items[2].file_name == "photo_14.jpg"
    assert items[2].file_size == 250000
    assert items[2].media_type == "photo"


# ---------------------------------------------------------------------------
# 6. Download: Progress Streaming, Metrics, File Copy, Overwrite, Target Modes
# ---------------------------------------------------------------------------


async def test_download_progress_streaming_and_file_copy(tmp_path: Path) -> None:
    """download() streams updateFile progress, computes metrics, copies file, and respects overwrite."""
    settings = _make_settings(tmp_path)
    td_internal_file = tmp_path / "td_files" / "video_internal.mp4"
    td_internal_file.parent.mkdir(parents=True, exist_ok=True)
    file_bytes = b"0123456789ABCDEF" * 65536  # 1 MiB
    td_internal_file.write_bytes(file_bytes)
    total_size = len(file_bytes)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(user_id=777, is_premium=True))
        elif t == "createPrivateChat":
            _reply(td, cid, req, {"@type": "chat", "id": 777})
        elif t == "getMessage":
            assert req["chat_id"] == 777
            assert req["message_id"] == 42 << 20
            _reply(
                td,
                cid,
                req,
                _make_document_message(
                    td_msg_id=42 << 20,
                    chat_id=777,
                    file_id=303,
                    file_name="../../unsafe/movie.mp4",
                    file_size=total_size,
                    completed=False,
                ),
            )
        elif t == "downloadFile":
            assert req["file_id"] == 303
            assert req["priority"] == 32
            assert req["synchronous"] is False
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 303,
                    "size": total_size,
                    "local": {
                        "@type": "localFile",
                        "path": "",
                        "is_downloading_active": True,
                        "is_downloading_completed": False,
                        "downloaded_size": 0,
                    },
                },
            )

            def stream_updates() -> None:
                for frac in (0.25, 0.5, 0.75):
                    time.sleep(0.01)
                    td.push(
                        {
                            "@type": "updateFile",
                            "file": {
                                "@type": "file",
                                "id": 303,
                                "size": total_size,
                                "local": {
                                    "@type": "localFile",
                                    "path": "",
                                    "is_downloading_active": True,
                                    "is_downloading_completed": False,
                                    "downloaded_size": int(total_size * frac),
                                },
                            },
                        },
                        client_id=cid,
                    )
                time.sleep(0.01)
                td.push(
                    {
                        "@type": "updateFile",
                        "file": {
                            "@type": "file",
                            "id": 303,
                            "size": total_size,
                            "local": {
                                "@type": "localFile",
                                "path": str(td_internal_file),
                                "is_downloading_active": False,
                                "is_downloading_completed": True,
                                "downloaded_size": total_size,
                            },
                        },
                    },
                    client_id=cid,
                )

            threading.Thread(target=stream_updates, daemon=True).start()
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    events: list[ProgressEvent] = []
    out_dir = tmp_path / "downloads"

    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        # First download: path traversal sanitized to "movie.mp4"
        res1 = await backend.download(
            parse_target("me:42"),
            out_dir,
            on_progress=events.append,
            overwrite=True,
        )
        assert res1.backend == "tdlib"
        assert res1.file_name == "movie.mp4"
        assert res1.file_path == out_dir / "movie.mp4"
        assert res1.file_path.read_bytes() == file_bytes
        assert res1.total_bytes == total_size
        assert res1.elapsed_seconds > 0
        assert res1.average_bps > 0
        assert res1.peak_bps >= res1.average_bps
        assert res1.is_premium is True
        assert res1.connections == 8

        assert len(events) >= 4
        assert events[-1].downloaded_bytes == total_size
        assert events[-1].total_bytes == total_size
        assert events[-1].instant_bps > 0
        assert events[-1].file_name == "movie.mp4"

        # Second download with overwrite=False must NOT overwrite movie.mp4.
        # Unlink before writing sentinel so POSIX hardlinks on Linux do not
        # mutate TDLib's cached `td_internal_file` inode in place.
        sentinel = b"ORIGINAL-CONTENT"
        (out_dir / "movie.mp4").unlink()
        (out_dir / "movie.mp4").write_bytes(sentinel)
        res2 = await backend.download(
            parse_target("me:42"),
            out_dir,
            overwrite=False,
        )
        assert (out_dir / "movie.mp4").read_bytes() == sentinel
        assert res2.file_path == out_dir / "movie_1.mp4"
        assert res2.file_name == "movie_1.mp4"
        assert res2.file_path.read_bytes() == file_bytes


async def test_download_no_cache_calls_delete_file_first(tmp_path: Path) -> None:
    """When no_cache=True and file is already completed locally, deleteFile precedes downloadFile."""
    settings = _make_settings(tmp_path)
    src = tmp_path / "cached.bin"
    src.write_bytes(b"X" * 4096)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "getMessageLinkInfo":
            assert req["url"] == "https://t.me/c/123456/88"
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -100123456,
                    "message": _make_document_message(
                        td_msg_id=88 << 20,
                        chat_id=-100123456,
                        file_id=909,
                        file_name="bench.bin",
                        file_size=4096,
                        completed=True,
                        local_path=str(src),
                    ),
                },
            )
        elif t == "deleteFile":
            assert req["file_id"] == 909
            _reply(td, cid, req, {"@type": "ok"})
        elif t == "downloadFile":
            if not src.exists():
                src.write_bytes(b"X" * 4096)
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 909,
                    "size": 4096,
                    "local": {
                        "@type": "localFile",
                        "path": str(src),
                        "is_downloading_active": False,
                        "is_downloading_completed": True,
                        "downloaded_size": 4096,
                    },
                },
            )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        # First with no_cache=True -> must call deleteFile before downloadFile
        res = await backend.download(
            parse_target("t.me/c/123456/88"),
            tmp_path / "out",
            filename="custom.bin",
            no_cache=True,
        )
        assert res.file_name == "custom.bin"
        assert res.extra["no_cache"] is True
        assert res.extra["finalize_method"] == "move"

        req_types = [r["@type"] for _, r in fake_td.sent]
        assert "deleteFile" in req_types
        assert req_types.index("deleteFile") < req_types.index("downloadFile")

        # Second with no_cache=False -> must NOT call deleteFile again
        fake_td.sent.clear()
        await backend.download(
            parse_target("https://t.me/c/123456/88"),
            tmp_path / "out",
            no_cache=False,
        )
        req_types_cached = [r["@type"] for _, r in fake_td.sent]
        assert "deleteFile" not in req_types_cached
        assert "downloadFile" in req_types_cached


async def test_download_raw_msg_id_fallback(tmp_path: Path) -> None:
    """getMessage falls back to raw msg_id if shifted (msg_id << 20) returns TDLib error."""
    settings = _make_settings(tmp_path)
    src = tmp_path / "raw.bin"
    src.write_bytes(b"RAW-DATA")

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=False))
        elif t == "getMessage":
            if req["message_id"] == 55 << 20:
                _reply(td, cid, req, {"@type": "error", "code": 404, "message": "Not Found"})
            else:
                assert req["message_id"] == 55
                _reply(
                    td,
                    cid,
                    req,
                    _make_document_message(
                        td_msg_id=55,
                        chat_id=-100999,
                        file_id=77,
                        file_name="raw.bin",
                        file_size=8,
                        completed=True,
                        local_path=str(src),
                    ),
                )
        elif t == "downloadFile":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 77,
                    "size": 8,
                    "local": {
                        "@type": "localFile",
                        "path": str(src),
                        "is_downloading_active": False,
                        "is_downloading_completed": True,
                        "downloaded_size": 8,
                    },
                },
            )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        res = await backend.download(parse_target("-100999:55"), tmp_path / "out")

    assert res.file_path.read_bytes() == b"RAW-DATA"
    get_msg_ids = [r["message_id"] for _, r in fake_td.sent if r["@type"] == "getMessage"]
    assert get_msg_ids == [55 << 20, 55]


# ---------------------------------------------------------------------------
# 7. Error Handling & Edge Cases
# ---------------------------------------------------------------------------


async def test_error_handling_tdlib_error_and_aborted_download(tmp_path: Path) -> None:
    """TDLib @type=error raises TdlibError, text-only message raises ValueError, abort raises TdlibError."""
    settings = _make_settings(tmp_path)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=False))
        elif t == "getMessageLinkInfo":
            url = req["url"]
            if url.endswith("/1"):
                _reply(
                    td,
                    cid,
                    req,
                    {"@type": "error", "code": 400, "message": "CHANNEL_PRIVATE"},
                )
            elif url.endswith("/2"):
                _reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "messageLinkInfo",
                        "chat_id": -1001,
                        "message": {
                            "@type": "message",
                            "id": 2 << 20,
                            "chat_id": -1001,
                            "content": {
                                "@type": "messageText",
                                "text": {"@type": "formattedText", "text": "no media"},
                            },
                        },
                    },
                )
            else:
                _reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "messageLinkInfo",
                        "chat_id": -1001,
                        "message": _make_document_message(
                            td_msg_id=3 << 20,
                            chat_id=-1001,
                            file_id=404,
                            file_name="broken.bin",
                            file_size=1000,
                        ),
                    },
                )
        elif t == "downloadFile":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 404,
                    "size": 1000,
                    "local": {
                        "@type": "localFile",
                        "path": "",
                        "is_downloading_active": True,
                        "is_downloading_completed": False,
                        "downloaded_size": 100,
                    },
                },
            )
            td.push(
                {
                    "@type": "updateFile",
                    "file": {
                        "@type": "file",
                        "id": 404,
                        "size": 1000,
                        "local": {
                            "@type": "localFile",
                            "path": "",
                            "is_downloading_active": False,
                            "is_downloading_completed": False,
                            "downloaded_size": 100,
                        },
                    },
                },
                client_id=cid,
            )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        with pytest.raises(TdlibError) as exc_info:
            await backend.download(parse_target("https://t.me/privchan/1"), tmp_path / "out")
        assert exc_info.value.code == 400
        assert "CHANNEL_PRIVATE" in str(exc_info.value)

        with pytest.raises(ValueError, match="does not contain downloadable media"):
            await backend.download(parse_target("https://t.me/privchan/2"), tmp_path / "out")

        with pytest.raises(TdlibError, match="stopped downloading"):
            await backend.download(parse_target("https://t.me/privchan/3"), tmp_path / "out")


async def test_whoami_unauthorized_does_not_prompt(tmp_path: Path) -> None:
    """whoami() returns authorized=False cleanly when session is not yet logged in."""
    settings = _make_settings(tmp_path)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateWaitTdlibParameters"})
        elif t == "setTdlibParameters":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateWaitPhoneNumber"})
        elif t == "getOption" and req.get("name") == "version":
            _reply(td, cid, req, {"@type": "optionValueString", "value": "1.8.71"})
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        status = await backend.whoami()

    assert status.backend == "tdlib"
    assert status.authorized is False
    assert status.engine_version == "1.8.71"


async def test_authorize_missing_credentials_raises_value_error(tmp_path: Path) -> None:
    """Missing TG_API_ID/TG_API_HASH raises a helpful ValueError during setTdlibParameters."""
    settings = _make_settings(tmp_path, api_id=None, api_hash=None)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateWaitTdlibParameters"})
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        with pytest.raises(ValueError, match="Missing Telegram API credentials"):
            await backend.authorize()


async def test_update_option_and_all_media_types_and_registry(tmp_path: Path) -> None:
    """Verify backend registry, updateOption routing, and audio/animation/voice/videoNote parsing."""
    from telegram_premium_download.backends import create_backend
    from telegram_premium_download.backends.tdlib_backend import (
        _extract_media_from_message,
    )

    settings = _make_settings(tmp_path)
    reg_backend = create_backend("tdlib", settings)
    assert isinstance(reg_backend, TdlibBackend)
    assert isinstance(reg_backend, DownloaderBackend)

    # Verify remaining media content types
    samples = [
        (
            {
                "content": {
                    "@type": "messageAudio",
                    "audio": {
                        "file_name": "track.flac",
                        "mime_type": "audio/flac",
                        "audio": {"id": 21, "size": 5000},
                    },
                }
            },
            "audio",
            "track.flac",
        ),
        (
            {
                "content": {
                    "@type": "messageAnimation",
                    "animation": {
                        "file_name": "funny.mp4",
                        "mime_type": "video/mp4",
                        "animation": {"id": 22, "size": 3000},
                    },
                }
            },
            "animation",
            "funny.mp4",
        ),
        (
            {
                "content": {
                    "@type": "messageVoiceNote",
                    "voice_note": {
                        "mime_type": "audio/ogg",
                        "voice": {"id": 23, "size": 1200},
                    },
                }
            },
            "voice",
            "voice_23.ogg",
        ),
        (
            {
                "content": {
                    "@type": "messageVideoNote",
                    "video_note": {"video": {"id": 24, "size": 4500}},
                }
            },
            "video_note",
            "video_note_24.mp4",
        ),
    ]
    for msg, expected_type, expected_name in samples:
        extracted = _extract_media_from_message(msg)
        assert extracted is not None
        assert extracted.media_type == expected_type
        assert extracted.file_name == expected_name

    # Verify updateOption routes my_dc_id into AccountStatus.dc_id
    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            td.push(
                {
                    "@type": "updateOption",
                    "name": "my_dc_id",
                    "value": {"@type": "optionValueInteger", "value": "2"},
                },
                client_id=cid,
            )
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getOption" and req.get("name") == "version":
            _reply(td, cid, req, {"@type": "optionValueString", "value": "1.8.71"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        status = await backend.whoami()
    assert status.authorized is True
    assert status.dc_id == 2
    assert status.extra["download_sessions"] == 8
    assert status.extra["window_mib"] == 16


# ---------------------------------------------------------------------------
# 8. O(1) Zero-Copy Finalization & Separate Finalize Timing
# ---------------------------------------------------------------------------


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS APFS clonefile(2) test")
def test_materialize_output_file_macos_clonefile(tmp_path: Path) -> None:
    """On macOS APFS, _materialize_output_file uses real clonefile(2) with CoW isolation."""
    src = tmp_path / "td_cache" / "movie.bin"
    src.parent.mkdir(parents=True)
    payload = b"APFS-COW-CLONE-PAYLOAD-" * 4096
    src.write_bytes(payload)

    dst = tmp_path / "out" / "movie.bin"
    method = _materialize_output_file(src, dst, no_cache=False)

    assert method == "clonefile"
    assert dst.read_bytes() == payload
    assert src.exists()
    assert dst.stat().st_ino != src.stat().st_ino

    # Mutating destination must NOT alter TDLib's cached source (Copy-on-Write isolation)
    dst.write_bytes(b"MODIFIED-BY-USER")
    assert src.read_bytes() == payload

    # Overwriting an existing destination replaces atomically and leaves no temp files
    method2 = _materialize_output_file(src, dst, no_cache=False)
    assert method2 == "clonefile"
    assert dst.read_bytes() == payload
    assert not list(dst.parent.glob("*.tgdl.tmp"))


def test_materialize_output_file_hardlink_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Falls back to atomic os.link hardlink on same filesystem when clonefile is unavailable."""
    monkeypatch.setattr(tdlib_mod, "_try_macos_clonefile", lambda _s, _d: False)

    src = tmp_path / "td_cache" / "clip.bin"
    src.parent.mkdir(parents=True)
    payload = b"HARDLINK-DATA" * 1024
    src.write_bytes(payload)

    dst = tmp_path / "out" / "clip.bin"
    method = _materialize_output_file(src, dst, no_cache=False)

    assert method == "hardlink"
    assert dst.read_bytes() == payload
    assert src.exists()
    assert dst.stat().st_ino == src.stat().st_ino
    assert not list(dst.parent.glob("*.tgdl.tmp"))


def test_materialize_output_file_no_cache_move_fast_path(tmp_path: Path) -> None:
    """no_cache=True on same filesystem moves source atomically via os.replace."""
    src = tmp_path / "td_cache" / "bench.bin"
    src.parent.mkdir(parents=True)
    payload = b"MOVE-FAST-PATH" * 512
    src.write_bytes(payload)
    orig_ino = src.stat().st_ino

    dst = tmp_path / "out" / "bench.bin"
    method = _materialize_output_file(src, dst, no_cache=True)

    assert method == "move"
    assert dst.read_bytes() == payload
    assert not src.exists()
    assert dst.stat().st_ino == orig_ino


def test_materialize_output_file_cross_mount_copy_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Falls back to atomic shutil.copy2 + os.replace across mount boundaries."""
    src = tmp_path / "td_cache" / "cross.bin"
    src.parent.mkdir(parents=True)
    payload = b"CROSS-FS-COPY" * 1024
    src.write_bytes(payload)

    # Case A: different st_dev detected upfront
    monkeypatch.setattr(tdlib_mod, "_is_same_filesystem", lambda _s, _d: False)
    dst_a = tmp_path / "out_a" / "cross.bin"
    method_a = _materialize_output_file(src, dst_a, no_cache=False)
    assert method_a == "copy"
    assert dst_a.read_bytes() == payload
    assert src.exists()
    assert dst_a.stat().st_ino != src.stat().st_ino
    assert not list(dst_a.parent.glob("*.tgdl.tmp"))

    # Case B: same_fs reports True, but clonefile unavailable and os.link raises EXDEV
    monkeypatch.setattr(tdlib_mod, "_is_same_filesystem", lambda _s, _d: True)
    monkeypatch.setattr(tdlib_mod, "_try_macos_clonefile", lambda _s, _d: False)

    def _exdev_link(_src: Any, _dst: Any) -> None:
        raise OSError(errno.EXDEV, "Cross-device link")

    monkeypatch.setattr(os, "link", _exdev_link)
    dst_b = tmp_path / "out_b" / "cross.bin"
    method_b = _materialize_output_file(src, dst_b, no_cache=False)
    assert method_b == "copy"
    assert dst_b.read_bytes() == payload
    assert not list(dst_b.parent.glob("*.tgdl.tmp"))


async def test_download_finalize_seconds_separated_from_network_elapsed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """finalize_seconds is measured separately from network elapsed_seconds."""
    settings = _make_settings(tmp_path)
    src = tmp_path / "td_cache" / "timed.bin"
    src.parent.mkdir(parents=True)
    payload = b"T" * (64 * 1024)
    src.write_bytes(payload)

    real_materialize = tdlib_mod._materialize_output_file

    def slow_materialize(s: Path, d: Path, *, no_cache: bool = False) -> str:
        time.sleep(0.15)
        return real_materialize(s, d, no_cache=no_cache)

    monkeypatch.setattr(tdlib_mod, "_materialize_output_file", slow_materialize)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "getMessageLinkInfo":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -1001,
                    "message": _make_document_message(
                        td_msg_id=12 << 20,
                        chat_id=-1001,
                        file_id=612,
                        file_name="timed.bin",
                        file_size=len(payload),
                        completed=True,
                        local_path=str(src),
                    ),
                },
            )
        elif t == "downloadFile":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 612,
                    "size": len(payload),
                    "local": {
                        "@type": "localFile",
                        "path": str(src),
                        "is_downloading_active": False,
                        "is_downloading_completed": True,
                        "downloaded_size": len(payload),
                    },
                },
            )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        res = await backend.download(parse_target("https://t.me/testchan/12"), tmp_path / "out")

    # The patched finalize step sleeps for longer than this; Windows timers tick every ~16 ms.
    assert res.finalize_seconds >= 0.1
    assert res.elapsed_seconds < 0.14
    expected_method = "clonefile" if sys.platform == "darwin" else "hardlink"
    assert res.extra["finalize_method"] == expected_method
    assert res.file_path.read_bytes() == payload


# ---------------------------------------------------------------------------
# 9. Startup Option Tuning
# ---------------------------------------------------------------------------


async def test_startup_option_disable_persistent_network_statistics(tmp_path: Path) -> None:
    """start() sends best-effort setOption(disable_persistent_network_statistics=True)."""
    settings = _make_settings(tmp_path)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        if req["@type"] == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td):
        pass

    set_opts = [
        req
        for _, req in fake_td.sent
        if req.get("@type") == "setOption"
        and req.get("name") == "disable_persistent_network_statistics"
    ]
    assert len(set_opts) == 1
    assert set_opts[0]["value"] == {"@type": "optionValueBoolean", "value": True}


# ---------------------------------------------------------------------------
# 10. Connection State Tracking, Stall Watchdog & Auto-Recovery
# ---------------------------------------------------------------------------


async def test_update_connection_state_surfaces_status_note(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """updateConnectionState updates ProgressEvent.status_note and healthy_connections."""
    monkeypatch.setattr(tdlib_mod, "_HEARTBEAT_INTERVAL_SECONDS", 0.02)
    settings = _make_settings(tmp_path)
    src = tmp_path / "td_cache" / "conn.bin"
    src.parent.mkdir(parents=True)
    payload = b"C" * 8192
    src.write_bytes(payload)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "getMessageLinkInfo":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -1001,
                    "message": _make_document_message(
                        td_msg_id=20 << 20,
                        chat_id=-1001,
                        file_id=720,
                        file_name="conn.bin",
                        file_size=len(payload),
                    ),
                },
            )
        elif t == "downloadFile":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 720,
                    "size": len(payload),
                    "local": {
                        "@type": "localFile",
                        "path": "",
                        "is_downloading_active": True,
                        "is_downloading_completed": False,
                        "downloaded_size": 0,
                    },
                },
            )

            def push_states() -> None:
                time.sleep(0.01)
                td.push(
                    {
                        "@type": "updateConnectionState",
                        "state": {"@type": "connectionStateConnecting"},
                    },
                    client_id=cid,
                )
                time.sleep(0.04)
                td.push(
                    {
                        "@type": "updateConnectionState",
                        "state": {"@type": "connectionStateUpdating"},
                    },
                    client_id=cid,
                )
                td.push(
                    {
                        "@type": "updateFile",
                        "file": {
                            "@type": "file",
                            "id": 720,
                            "size": len(payload),
                            "local": {
                                "@type": "localFile",
                                "path": "",
                                "is_downloading_active": True,
                                "is_downloading_completed": False,
                                "downloaded_size": 4096,
                            },
                        },
                    },
                    client_id=cid,
                )
                time.sleep(0.02)
                td.push(
                    {
                        "@type": "updateConnectionState",
                        "state": {"@type": "connectionStateReady"},
                    },
                    client_id=cid,
                )
                td.push(
                    {
                        "@type": "updateFile",
                        "file": {
                            "@type": "file",
                            "id": 720,
                            "size": len(payload),
                            "local": {
                                "@type": "localFile",
                                "path": str(src),
                                "is_downloading_active": False,
                                "is_downloading_completed": True,
                                "downloaded_size": len(payload),
                            },
                        },
                    },
                    client_id=cid,
                )

            threading.Thread(target=push_states, daemon=True).start()
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    events: list[ProgressEvent] = []
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        res = await backend.download(
            parse_target("https://t.me/testchan/20"),
            tmp_path / "out",
            on_progress=events.append,
        )

    assert res.file_path.read_bytes() == payload
    connecting_events = [e for e in events if "Connecting" in e.status_note]
    assert connecting_events, (
        f"Expected connecting status_note, saw: {[e.status_note for e in events]}"
    )
    assert all(e.healthy_connections == 0 for e in connecting_events)
    assert any("Updating" in e.status_note for e in events)
    assert events[-1].status_note == ""
    assert events[-1].healthy_connections == 8


async def test_stall_watchdog_restarts_and_recovers_download(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stall watchdog triggers cancelDownloadFile -> downloadFile resume and completes cleanly."""
    monkeypatch.setattr(tdlib_mod, "_HEARTBEAT_INTERVAL_SECONDS", 0.02)
    settings = _make_settings(tmp_path, tdlib_max_stalls=3)
    object.__setattr__(settings, "tdlib_stall_timeout", 0.08)

    src = tmp_path / "td_cache" / "stalled.bin"
    src.parent.mkdir(parents=True)
    payload = b"S" * 16384
    src.write_bytes(payload)

    dl_calls = 0

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        nonlocal dl_calls
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "getMessageLinkInfo":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -1001,
                    "message": _make_document_message(
                        td_msg_id=30 << 20,
                        chat_id=-1001,
                        file_id=730,
                        file_name="stalled.bin",
                        file_size=len(payload),
                    ),
                },
            )
        elif t == "cancelDownloadFile":
            assert req["file_id"] == 730
            assert req["only_if_pending"] is False
            # Simulate real TDLib emitting active=False update on cancel before ok reply
            td.push(
                {
                    "@type": "updateFile",
                    "file": {
                        "@type": "file",
                        "id": 730,
                        "size": len(payload),
                        "local": {
                            "@type": "localFile",
                            "path": "",
                            "is_downloading_active": False,
                            "is_downloading_completed": False,
                            "downloaded_size": 4096,
                        },
                    },
                },
                client_id=cid,
            )
            _reply(td, cid, req, {"@type": "ok"})
        elif t == "downloadFile":
            dl_calls += 1
            if dl_calls == 1:
                # First call stalls at 25% with no further updates
                _reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "file",
                        "id": 730,
                        "size": len(payload),
                        "local": {
                            "@type": "localFile",
                            "path": "",
                            "is_downloading_active": True,
                            "is_downloading_completed": False,
                            "downloaded_size": 4096,
                        },
                    },
                )
            else:
                # Second call resumes and completes
                _reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "file",
                        "id": 730,
                        "size": len(payload),
                        "local": {
                            "@type": "localFile",
                            "path": "",
                            "is_downloading_active": True,
                            "is_downloading_completed": False,
                            "downloaded_size": 4096,
                        },
                    },
                )
                td.push(
                    {
                        "@type": "updateFile",
                        "file": {
                            "@type": "file",
                            "id": 730,
                            "size": len(payload),
                            "local": {
                                "@type": "localFile",
                                "path": str(src),
                                "is_downloading_active": False,
                                "is_downloading_completed": True,
                                "downloaded_size": len(payload),
                            },
                        },
                    },
                    client_id=cid,
                )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    events: list[ProgressEvent] = []
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        res = await backend.download(
            parse_target("https://t.me/testchan/30"),
            tmp_path / "out",
            on_progress=events.append,
        )

    assert res.file_path.read_bytes() == payload
    assert res.retries == 1
    assert dl_calls == 2
    assert any(
        e.status_note == "Stall detected; restarting TDLib download..." and e.retries == 1
        for e in events
    )
    dl_flow = [
        req["@type"]
        for _, req in fake_td.sent
        if req["@type"] in ("downloadFile", "cancelDownloadFile")
    ]
    assert dl_flow == ["downloadFile", "cancelDownloadFile", "downloadFile"]


async def test_stall_watchdog_exhausts_max_stalls_and_raises(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When stalls exceed settings.tdlib_max_stalls, download raises TdlibError(408)."""
    monkeypatch.setattr(tdlib_mod, "_HEARTBEAT_INTERVAL_SECONDS", 0.01)
    settings = _make_settings(tmp_path, tdlib_max_stalls=1)
    object.__setattr__(settings, "tdlib_stall_timeout", 0.04)

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=False))
        elif t == "getMessageLinkInfo":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -1001,
                    "message": _make_document_message(
                        td_msg_id=31 << 20,
                        chat_id=-1001,
                        file_id=731,
                        file_name="forever_stalled.bin",
                        file_size=4096,
                    ),
                },
            )
        elif t == "cancelDownloadFile":
            _reply(td, cid, req, {"@type": "ok"})
        elif t == "downloadFile":
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "file",
                    "id": 731,
                    "size": 4096,
                    "local": {
                        "@type": "localFile",
                        "path": "",
                        "is_downloading_active": True,
                        "is_downloading_completed": False,
                        "downloaded_size": 0,
                    },
                },
            )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        with pytest.raises(TdlibError, match="stalled") as exc_info:
            await backend.download(parse_target("https://t.me/testchan/31"), tmp_path / "out")

    assert exc_info.value.code == 408
    cancels = [req for _, req in fake_td.sent if req["@type"] == "cancelDownloadFile"]
    assert len(cancels) == 1


async def test_stale_file_reference_error_auto_recovers_by_reresolving(tmp_path: Path) -> None:
    """downloadFile 400/FILE_REFERENCE error triggers a message re-resolve and succeeds."""
    settings = _make_settings(tmp_path)
    src = tmp_path / "td_cache" / "refreshed.bin"
    src.parent.mkdir(parents=True)
    payload = b"FRESH-REF-DATA" * 512
    src.write_bytes(payload)

    resolve_calls = 0

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        nonlocal resolve_calls
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "getMessageLinkInfo":
            resolve_calls += 1
            fid = 801 if resolve_calls == 1 else 802
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -1001,
                    "message": _make_document_message(
                        td_msg_id=40 << 20,
                        chat_id=-1001,
                        file_id=fid,
                        file_name="refreshed.bin",
                        file_size=len(payload),
                    ),
                },
            )
        elif t == "downloadFile":
            if req["file_id"] == 801:
                _reply(
                    td,
                    cid,
                    req,
                    {"@type": "error", "code": 400, "message": "FILE_REFERENCE_EXPIRED"},
                )
            else:
                assert req["file_id"] == 802
                _reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "file",
                        "id": 802,
                        "size": len(payload),
                        "local": {
                            "@type": "localFile",
                            "path": str(src),
                            "is_downloading_active": False,
                            "is_downloading_completed": True,
                            "downloaded_size": len(payload),
                        },
                    },
                )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    events: list[ProgressEvent] = []
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        res = await backend.download(
            parse_target("https://t.me/testchan/40"),
            tmp_path / "out",
            on_progress=events.append,
        )
        assert backend._file_queues == {}

    assert resolve_calls == 2
    assert res.retries == 1
    assert res.extra["file_id"] == 802
    assert res.file_path.read_bytes() == payload
    assert any(e.retries == 1 and "file reference" in e.status_note.lower() for e in events)


async def test_unexpected_abort_auto_recovers_by_reresolving(tmp_path: Path) -> None:
    """Unexpected active=False/completed=False update re-resolves message once and succeeds."""
    settings = _make_settings(tmp_path)
    src = tmp_path / "td_cache" / "recovered.bin"
    src.parent.mkdir(parents=True)
    payload = b"RECOVERED-ABORT" * 512
    src.write_bytes(payload)

    resolve_calls = 0

    def handler(td: FakeTdjson, cid: int, req: dict[str, Any]) -> None:
        nonlocal resolve_calls
        t = req["@type"]
        if t == "getAuthorizationState":
            _reply(td, cid, req, {"@type": "authorizationStateReady"})
        elif t == "getMe":
            _reply(td, cid, req, _make_user(is_premium=True))
        elif t == "getMessageLinkInfo":
            resolve_calls += 1
            fid = 901 if resolve_calls == 1 else 902
            _reply(
                td,
                cid,
                req,
                {
                    "@type": "messageLinkInfo",
                    "chat_id": -1001,
                    "message": _make_document_message(
                        td_msg_id=41 << 20,
                        chat_id=-1001,
                        file_id=fid,
                        file_name="recovered.bin",
                        file_size=len(payload),
                    ),
                },
            )
        elif t == "downloadFile":
            if req["file_id"] == 901:
                _reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "file",
                        "id": 901,
                        "size": len(payload),
                        "local": {
                            "@type": "localFile",
                            "path": "",
                            "is_downloading_active": True,
                            "is_downloading_completed": False,
                            "downloaded_size": 512,
                        },
                    },
                )
                td.push(
                    {
                        "@type": "updateFile",
                        "file": {
                            "@type": "file",
                            "id": 901,
                            "size": len(payload),
                            "local": {
                                "@type": "localFile",
                                "path": "",
                                "is_downloading_active": False,
                                "is_downloading_completed": False,
                                "downloaded_size": 512,
                            },
                        },
                    },
                    client_id=cid,
                )
            else:
                assert req["file_id"] == 902
                _reply(
                    td,
                    cid,
                    req,
                    {
                        "@type": "file",
                        "id": 902,
                        "size": len(payload),
                        "local": {
                            "@type": "localFile",
                            "path": "",
                            "is_downloading_active": True,
                            "is_downloading_completed": False,
                            "downloaded_size": 512,
                        },
                    },
                )
                td.push(
                    {
                        "@type": "updateFile",
                        "file": {
                            "@type": "file",
                            "id": 902,
                            "size": len(payload),
                            "local": {
                                "@type": "localFile",
                                "path": str(src),
                                "is_downloading_active": False,
                                "is_downloading_completed": True,
                                "downloaded_size": len(payload),
                            },
                        },
                    },
                    client_id=cid,
                )
        elif t == "close":
            _reply(td, cid, req, {"@type": "ok"})
            _auth_update(td, cid, {"@type": "authorizationStateClosed"})

    fake_td = FakeTdjson(handler)
    async with TdlibBackend(settings, tdjson_module=fake_td) as backend:
        res = await backend.download(parse_target("https://t.me/testchan/41"), tmp_path / "out")
        assert backend._file_queues == {}

    assert resolve_calls == 2
    assert res.retries == 1
    assert res.extra["file_id"] == 902
    assert res.file_path.read_bytes() == payload
