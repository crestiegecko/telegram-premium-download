"""TDLib C++ (libtdjson) high-speed Telegram Premium download backend."""

from __future__ import annotations

import asyncio
import ctypes
import inspect
import json
import logging
import os
import platform
import re
import shutil
import sys
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .. import __version__
from ..config import Settings
from ..models import (
    AccountStatus,
    ChatSummary,
    DownloadResult,
    DownloadTarget,
    ForumTopicInfo,
    MediaFilter,
    MediaItem,
    ProgressEvent,
)
from ..protocol import (
    AuthPromptCallback,
    ProgressCallback,
    QrCodeCallback,
)
from .destinations import DestinationClaims

logger = logging.getLogger(__name__)

_UNAUTHENTICATED_STATES = frozenset(
    {
        "authorizationStateWaitPhoneNumber",
        "authorizationStateWaitOtherDeviceConfirmation",
        "authorizationStateWaitCode",
        "authorizationStateWaitPassword",
        "authorizationStateWaitEmailAddress",
        "authorizationStateWaitEmailCode",
        "authorizationStateWaitRegistration",
    }
)

_TDLIB_MSG_ID_SHIFT = 20
_TDLIB_MSG_ID_UNIT = 1 << _TDLIB_MSG_ID_SHIFT
_PROGRESS_WINDOW_SECONDS = 0.5
_HEARTBEAT_INTERVAL_SECONDS = 1.0
_MAX_REF_RETRIES = 1
_SCAN_PAGE_FLUSH_SIZE = 100
_UNSAFE_LABEL_CHARS_RE = re.compile(r'[/\\:*?"<>|\x00-\x1f]+')
_WHITESPACE_RE = re.compile(r"\s+")


def _tdlib_to_api_msg_id(td_msg_id: int) -> int:
    """Convert a TDLib shifted message ID to standard Telegram API message ID."""
    return td_msg_id >> _TDLIB_MSG_ID_SHIFT if td_msg_id >= _TDLIB_MSG_ID_UNIT else td_msg_id


def _sanitize_label_segment(raw_value: str) -> str:
    """Sanitize a chat or topic name into a safe single folder segment."""
    cleaned = _UNSAFE_LABEL_CHARS_RE.sub("", raw_value).strip()
    cleaned = _WHITESPACE_RE.sub("_", cleaned)
    cleaned = cleaned.strip("._")
    if cleaned in ("", ".", ".."):
        return ""
    return cleaned


def _build_source_label(chat_label: str, topic_label: str | None = None) -> str:
    """Build a filesystem-safe ``chat`` or ``chat/topic`` label."""
    base = _sanitize_label_segment(chat_label) or "chat"
    if topic_label:
        sub = _sanitize_label_segment(topic_label)
        if sub:
            return f"{base}/{sub}"
    return base


def _target_for_sibling_message(target: DownloadTarget, msg_id: int) -> DownloadTarget:
    """Build a DownloadTarget for a sibling message in the same chat/album."""
    if msg_id == target.message_id:
        return target
    if target.kind == "public_link" and target.username:
        return DownloadTarget(
            raw=f"https://t.me/{target.username}/{msg_id}",
            kind="public_link",
            username=target.username,
            chat_ref=target.chat_ref,
            message_id=msg_id,
        )
    if target.kind == "private_link" and target.channel_id is not None:
        return DownloadTarget(
            raw=f"https://t.me/c/{target.channel_id}/{msg_id}",
            kind="private_link",
            channel_id=target.channel_id,
            chat_ref=target.chat_ref,
            message_id=msg_id,
        )
    if target.kind == "saved_messages":
        return DownloadTarget(
            raw=f"me:{msg_id}",
            kind="saved_messages",
            chat_ref="me",
            message_id=msg_id,
        )
    return DownloadTarget(
        raw=f"{target.chat_ref}:{msg_id}",
        kind="chat_message",
        chat_ref=target.chat_ref,
        message_id=msg_id,
    )


_CONNECTION_STATE_LABELS: dict[str, str] = {
    "connectionStateWaitingForNetwork": "Waiting for network...",
    "connectionStateConnectingToProxy": "Connecting to proxy...",
    "connectionStateConnecting": "Connecting to Telegram...",
    "connectionStateUpdating": "Updating Telegram state...",
}
_DISCONNECTED_STATES = frozenset(
    {
        "connectionStateWaitingForNetwork",
        "connectionStateConnectingToProxy",
        "connectionStateConnecting",
    }
)

_CLONEFILE_FN: Any = None
_CLONEFILE_CHECKED: bool = False


class TdlibError(RuntimeError):
    """Error returned by TDLib JSON interface (`@type == 'error'`)."""

    def __init__(self, code: int, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"TDLib error {code}: {message}")


@dataclass(slots=True)
class _ExtractedMedia:
    """Normalized media metadata extracted from a TDLib message object."""

    file: dict[str, Any]
    file_name: str
    file_size: int
    mime_type: str
    media_type: str
    caption: str


def _parse_option_value(value_obj: dict[str, Any] | None) -> Any:
    """Convert a TDLib `optionValue*` object into a plain Python value."""
    if not value_obj:
        return None
    opt_type = value_obj.get("@type")
    if opt_type == "optionValueBoolean":
        return bool(value_obj.get("value", False))
    if opt_type == "optionValueInteger":
        raw_val = value_obj.get("value", 0)
        try:
            return int(raw_val)
        except (TypeError, ValueError):
            return 0
    if opt_type == "optionValueString":
        return str(value_obj.get("value", ""))
    return None


def _extract_username(user: dict[str, Any]) -> str | None:
    """Extract primary username from a TDLib `user` object (1.8.x and legacy)."""
    usernames = user.get("usernames")
    if isinstance(usernames, dict):
        editable = usernames.get("editable_username")
        if editable:
            return str(editable)
        active = usernames.get("active_usernames")
        if isinstance(active, list) and active:
            return str(active[0])
    legacy = user.get("username")
    return str(legacy) if legacy else None


def _extract_full_name(user: dict[str, Any]) -> str | None:
    """Combine TDLib user first_name and last_name into a display name."""
    first = str(user.get("first_name") or "").strip()
    last = str(user.get("last_name") or "").strip()
    combined = f"{first} {last}".strip()
    return combined or None


def _sanitize_filename(name: str) -> str:
    """Strip directory components and control chars from a filename."""
    cleaned = Path(name.replace("\\", "/")).name.strip()
    return cleaned or "download.bin"


def _resolve_output_path(output_dir: Path, file_name: str, *, overwrite: bool) -> Path:
    """Return final destination path inside output_dir, avoiding clobber if overwrite=False."""
    base = output_dir / file_name
    if overwrite or not base.exists():
        return base

    stem = base.stem
    suffix = base.suffix
    counter = 1
    while True:
        candidate = output_dir / f"{stem}_{counter}{suffix}"
        if not candidate.exists():
            return candidate
        counter += 1


def _tdlib_part_size(file_size: int) -> int:
    """Compute TDLib PartsManager chunk size (64 KiB .. 512 KiB) for a file size."""
    part_size = 64 * 1024
    max_part_size = 512 * 1024
    max_part_count = 4000
    while part_size < max_part_size and file_size > part_size * max_part_count:
        part_size *= 2
    return part_size


def _is_stale_file_error(exc: TdlibError) -> bool:
    """Return True if a TDLib downloadFile error indicates a stale file_id or file_reference."""
    msg = exc.message.upper()
    return (
        exc.code == 400
        or "FILE_REFERENCE" in msg
        or "FILE_ID" in msg
        or "FILE NOT FOUND" in msg
        or "400" in msg
    )


def _get_macos_clonefile() -> Any:
    """Lazily resolve Darwin `clonefile(2)` from libSystem, or return None if unavailable."""
    global _CLONEFILE_FN, _CLONEFILE_CHECKED
    if sys.platform != "darwin":
        return None
    if _CLONEFILE_CHECKED:
        return _CLONEFILE_FN
    _CLONEFILE_CHECKED = True
    for lib_name in ("/usr/lib/libSystem.B.dylib", None):
        try:
            libc = ctypes.CDLL(lib_name, use_errno=True)
            fn = libc.clonefile
            fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
            fn.restype = ctypes.c_int
            _CLONEFILE_FN = fn
            return _CLONEFILE_FN
        except (OSError, AttributeError):
            continue
    return None


def _try_macos_clonefile(src_path: Path, dst_temp_path: Path) -> bool:
    """Attempt O(1) APFS Copy-on-Write clone via Darwin `clonefile(2)`."""
    if sys.platform != "darwin":
        return False
    clonefile = _get_macos_clonefile()
    if clonefile is None:
        return False
    try:
        rc = int(clonefile(os.fsencode(src_path), os.fsencode(dst_temp_path), 0))
    except OSError:
        return False
    return rc == 0


def _is_same_filesystem(src_path: Path, dst_dir: Path) -> bool:
    """Return True if `src_path` and `dst_dir` reside on the same filesystem device."""
    try:
        return src_path.stat().st_dev == dst_dir.stat().st_dev
    except OSError:
        return False


def _make_temp_sibling(dest_path: Path) -> Path:
    """Return a unique hidden sibling temp path inside `dest_path.parent`."""
    return dest_path.parent / f".{dest_path.name}.{uuid.uuid4().hex[:8]}.tgdl.tmp"


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def _materialize_output_file(
    src_path: Path,
    dest_path: Path,
    *,
    no_cache: bool = False,
) -> str:
    """Atomically materialize TDLib's completed file at `dest_path` using O(1) zero-copy when possible.

    Strategy order:
      0. Same resolved path -> ``"same_path"``
      1. ``no_cache=True`` on same filesystem -> atomic ``os.replace(src, dst)`` (``"move"``)
      2. macOS APFS CoW -> ``clonefile(src, tmp, 0)`` + ``os.replace(tmp, dst)`` (``"clonefile"``)
      3. Same filesystem -> ``os.link(src, tmp)`` + ``os.replace(tmp, dst)`` (``"hardlink"``)
      4. Cross-filesystem fallback -> ``shutil.copy2(src, tmp)`` + ``os.replace(tmp, dst)`` (``"copy"``)

    Returns the finalization strategy name used.
    """
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        if src_path.resolve() == dest_path.resolve():
            return "same_path"
    except OSError:
        pass

    same_fs = _is_same_filesystem(src_path, dest_path.parent)

    # 1. Atomic move fast-path when TDLib cache does not need to be retained
    if no_cache and same_fs:
        try:
            os.replace(src_path, dest_path)
            return "move"
        except OSError:
            pass

    # 2. macOS APFS Copy-on-Write clone (O(1), zero disk duplication, preserves TDLib cache)
    if sys.platform == "darwin" and same_fs:
        temp_path = _make_temp_sibling(dest_path)
        try:
            if _try_macos_clonefile(src_path, temp_path):
                os.replace(temp_path, dest_path)
                return "clonefile"
        except OSError:
            pass
        _unlink_quietly(temp_path)

    # 3. Same-filesystem hardlink fallback (O(1), zero disk duplication)
    if same_fs:
        temp_path = _make_temp_sibling(dest_path)
        try:
            os.link(src_path, temp_path)
            os.replace(temp_path, dest_path)
            return "hardlink"
        except OSError:
            pass
        _unlink_quietly(temp_path)

    # 4. Cross-filesystem atomic copy fallback
    temp_path = _make_temp_sibling(dest_path)
    try:
        shutil.copy2(src_path, temp_path)
        os.replace(temp_path, dest_path)
        return "copy"
    except BaseException:
        _unlink_quietly(temp_path)
        raise


def _extract_media_from_message(message: dict[str, Any]) -> _ExtractedMedia | None:
    """Extract downloadable file metadata from a TDLib `message` object."""
    content = message.get("content")
    if not isinstance(content, dict):
        return None

    content_type = content.get("@type")
    caption_obj = content.get("caption")
    caption = str(caption_obj.get("text", "")) if isinstance(caption_obj, dict) else ""

    file_obj: dict[str, Any] | None = None
    file_name = ""
    mime_type = ""
    media_type = ""

    if content_type == "messageDocument":
        doc = content.get("document") or {}
        file_obj = doc.get("document")
        file_id = (file_obj or {}).get("id", 0)
        file_name = str(doc.get("file_name") or f"document_{file_id}")
        mime_type = str(doc.get("mime_type") or "")
        media_type = "document"
    elif content_type == "messageVideo":
        video = content.get("video") or {}
        file_obj = video.get("video")
        file_id = (file_obj or {}).get("id", 0)
        file_name = str(video.get("file_name") or f"video_{file_id}.mp4")
        mime_type = str(video.get("mime_type") or "video/mp4")
        media_type = "video"
    elif content_type == "messageAudio":
        audio = content.get("audio") or {}
        file_obj = audio.get("audio")
        file_id = (file_obj or {}).get("id", 0)
        file_name = str(audio.get("file_name") or f"audio_{file_id}.mp3")
        mime_type = str(audio.get("mime_type") or "audio/mpeg")
        media_type = "audio"
    elif content_type == "messageAnimation":
        anim = content.get("animation") or {}
        file_obj = anim.get("animation")
        file_id = (file_obj or {}).get("id", 0)
        file_name = str(anim.get("file_name") or f"animation_{file_id}.mp4")
        mime_type = str(anim.get("mime_type") or "video/mp4")
        media_type = "animation"
    elif content_type == "messageVoiceNote":
        voice = content.get("voice_note") or {}
        file_obj = voice.get("voice")
        file_id = (file_obj or {}).get("id", 0)
        file_name = f"voice_{file_id}.ogg"
        mime_type = str(voice.get("mime_type") or "audio/ogg")
        media_type = "voice"
    elif content_type == "messageVideoNote":
        vnote = content.get("video_note") or {}
        file_obj = vnote.get("video")
        file_id = (file_obj or {}).get("id", 0)
        file_name = f"video_note_{file_id}.mp4"
        mime_type = "video/mp4"
        media_type = "video_note"
    elif content_type == "messagePhoto":
        photo = content.get("photo") or {}
        sizes = photo.get("sizes") or []
        if sizes:
            best = max(
                sizes,
                key=lambda s: (
                    int(
                        (s.get("photo") or {}).get("size")
                        or (s.get("photo") or {}).get("expected_size")
                        or 0
                    ),
                    int(s.get("width", 0)) * int(s.get("height", 0)),
                ),
            )
            file_obj = best.get("photo")
            file_id = (file_obj or {}).get("id", 0)
            file_name = f"photo_{file_id}.jpg"
            mime_type = "image/jpeg"
            media_type = "photo"

    if not isinstance(file_obj, dict) or "id" not in file_obj:
        return None

    file_size = int(file_obj.get("size") or file_obj.get("expected_size") or 0)
    return _ExtractedMedia(
        file=file_obj,
        file_name=_sanitize_filename(file_name),
        file_size=file_size,
        mime_type=mime_type,
        media_type=media_type,
        caption=caption,
    )


async def _invoke_callback(cb: Any, arg: str) -> Any:
    """Invoke a sync or async user callback."""
    result = cb(arg)
    if inspect.isawaitable(result):
        return await result
    return result


class TdlibBackend:
    """TDLib C++ download backend using `tdjson` with Premium auto-restart support.

    Satisfies the :class:`DownloaderBackend` protocol.
    """

    name: str = "tdlib"

    def __init__(
        self,
        settings: Settings,
        tdjson_module: Any | None = None,
    ) -> None:
        self.settings = settings
        self._td = tdjson_module
        self.destination_claims = DestinationClaims()

        self._loop: asyncio.AbstractEventLoop | None = None
        self._client_id: int | None = None
        self._started: bool = False

        self._stop_event = threading.Event()
        self._receiver_thread: threading.Thread | None = None

        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._auth_state: dict[str, Any] | None = None
        self._auth_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._sent_tdlib_params: bool = False

        self._closing_events: dict[int, asyncio.Event] = {}
        self._file_queues: dict[int, list[asyncio.Queue[dict[str, Any]]]] = {}
        self._latest_files: dict[int, dict[str, Any]] = {}
        self._options: dict[str, Any] = {}

        self._is_premium: bool | None = None
        self._version: str | None = None
        self._restarted_for_premium: bool = False
        self._connection_state: str = "connectionStateReady"

    async def __aenter__(self) -> TdlibBackend:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    def _ensure_tdjson(self) -> Any:
        if self._td is None:
            import tdjson  # type: ignore[import-untyped]

            self._td = tdjson
        return self._td

    def _execute(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        td = self._ensure_tdjson()
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        res = td.td_execute(raw)
        if not res:
            return None
        if isinstance(res, (bytes, bytearray)):
            return json.loads(res.decode("utf-8"))
        return json.loads(res)

    async def start(self) -> None:
        """Initialize TDLib log verbosity, create a client, and start the receiver thread."""
        if self._started and self._client_id is not None:
            return

        self._loop = asyncio.get_running_loop()
        td = self._ensure_tdjson()

        self._execute(
            {
                "@type": "setLogVerbosityLevel",
                "new_verbosity_level": self.settings.tdlib_log_verbosity,
            }
        )

        (self.settings.tdlib_dir / "db").mkdir(parents=True, exist_ok=True)
        (self.settings.tdlib_dir / "files").mkdir(parents=True, exist_ok=True)

        self._reset_client_state()
        self._client_id = int(td.td_create_client_id())

        self._stop_event.clear()
        if self._receiver_thread is None or not self._receiver_thread.is_alive():
            self._receiver_thread = threading.Thread(
                target=self._receiver_loop,
                name="tdlib-receiver",
                daemon=True,
            )
            self._receiver_thread.start()

        self._started = True
        self._apply_startup_options()

    def _reset_client_state(self) -> None:
        self._auth_state = None
        self._sent_tdlib_params = False
        self._auth_queue = asyncio.Queue()
        self._latest_files.clear()
        self._connection_state = "connectionStateReady"

    def _send_no_wait(self, payload: dict[str, Any]) -> None:
        """Best-effort fire-and-forget JSON request to TDLib (does not await a reply)."""
        if self._client_id is None or self._td is None:
            return
        try:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._td.td_send(self._client_id, raw)
        except Exception:
            logger.debug(
                "Ignoring error sending best-effort TDLib request %s",
                payload.get("@type"),
            )

    def _apply_startup_options(self) -> None:
        """Apply best-effort TDLib tuning options to reduce SQLite disk writes during transfers."""
        self._send_no_wait(
            {
                "@type": "setOption",
                "name": "disable_persistent_network_statistics",
                "value": {"@type": "optionValueBoolean", "value": True},
            }
        )

    def _connection_status_note(self) -> str:
        """Return a concise user-facing connection status note when TDLib is not ready."""
        if self._connection_state == "connectionStateReady":
            return ""
        return _CONNECTION_STATE_LABELS.get(self._connection_state, self._connection_state)

    async def close(self) -> None:
        """Close the active TDLib client gracefully and stop the receiver thread."""
        if not self._started and self._receiver_thread is None:
            return

        if self._client_id is not None:
            await self._close_current_client()

        self._stop_event.set()
        thread = self._receiver_thread
        if thread is not None and thread.is_alive():
            await asyncio.to_thread(thread.join, 2.0)
        self._receiver_thread = None

        for extra, fut in list(self._pending.items()):
            if not fut.done():
                fut.set_exception(RuntimeError("TDLib backend closed."))
            self._pending.pop(extra, None)

        self._started = False

    async def _close_current_client(self, timeout: float = 5.0) -> None:
        cid = self._client_id
        if cid is None:
            return

        if (self._auth_state or {}).get("@type") == "authorizationStateClosed":
            self._client_id = None
            return

        closed_ev = asyncio.Event()
        self._closing_events[cid] = closed_ev
        try:
            try:
                await self._request({"@type": "close"}, timeout=timeout)
            except (TdlibError, TimeoutError, RuntimeError):
                pass

            try:
                await asyncio.wait_for(closed_ev.wait(), timeout=timeout)
            except TimeoutError:
                logger.debug("Timed out waiting for authorizationStateClosed on client %s", cid)
        finally:
            self._closing_events.pop(cid, None)
            self._client_id = None

    def _receiver_loop(self) -> None:
        """Single dedicated receiver thread draining `td_receive(0.2)`."""
        td = self._td
        assert td is not None

        while not self._stop_event.is_set():
            try:
                raw = td.td_receive(0.2)
            except Exception:
                if self._stop_event.is_set():
                    break
                logger.exception("Error calling td_receive")
                time.sleep(0.05)
                continue

            if not raw:
                continue

            try:
                if isinstance(raw, (bytes, bytearray)):
                    event = json.loads(raw.decode("utf-8"))
                else:
                    event = json.loads(raw)
            except Exception:
                logger.exception("Failed to decode TDLib JSON payload")
                continue

            loop = self._loop
            if loop is None or loop.is_closed():
                break

            try:
                loop.call_soon_threadsafe(self._handle_incoming, event)
            except RuntimeError:
                break

    def _handle_incoming(self, event: dict[str, Any]) -> None:
        """Dispatch decoded TDLib responses and updates on the asyncio event loop thread."""
        msg_client_id = event.get("@client_id")

        if (
            msg_client_id is not None
            and self._client_id is not None
            and msg_client_id != self._client_id
        ):
            if msg_client_id in self._closing_events:
                if event.get("@type") == "updateAuthorizationState":
                    state_type = (event.get("authorization_state") or {}).get("@type")
                    if state_type == "authorizationStateClosed":
                        self._closing_events[msg_client_id].set()
            return

        extra = event.get("@extra")
        if extra is not None:
            fut = self._pending.pop(str(extra), None)
            if fut is not None and not fut.done():
                if event.get("@type") == "error":
                    fut.set_exception(
                        TdlibError(
                            int(event.get("code", 0)),
                            str(event.get("message", "Unknown TDLib error")),
                        )
                    )
                else:
                    fut.set_result(event)
            return

        event_type = event.get("@type")
        if event_type == "updateAuthorizationState":
            auth_state = event.get("authorization_state")
            if isinstance(auth_state, dict):
                self._auth_state = auth_state
                self._auth_queue.put_nowait(auth_state)
                if auth_state.get("@type") == "authorizationStateClosed":
                    if msg_client_id is not None and msg_client_id in self._closing_events:
                        self._closing_events[msg_client_id].set()
                    elif msg_client_id is None:
                        for ev in self._closing_events.values():
                            ev.set()
        elif event_type == "updateFile":
            file_obj = event.get("file")
            if isinstance(file_obj, dict) and "id" in file_obj:
                file_id = int(file_obj["id"])
                self._latest_files[file_id] = file_obj
                for q in list(self._file_queues.get(file_id, ())):
                    q.put_nowait(file_obj)
        elif event_type == "updateOption":
            name = event.get("name")
            if isinstance(name, str):
                parsed = _parse_option_value(event.get("value"))
                self._options[name] = parsed
                if name == "version" and isinstance(parsed, str):
                    self._version = parsed
                elif name == "is_premium" and isinstance(parsed, bool):
                    self._is_premium = parsed
        elif event_type == "updateConnectionState":
            conn_state = event.get("state")
            if isinstance(conn_state, dict):
                state_type = conn_state.get("@type")
                if isinstance(state_type, str) and state_type:
                    self._connection_state = state_type

    async def _request(
        self,
        payload: dict[str, Any],
        *,
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        """Send a JSON request to TDLib and await its `@extra`-correlated response."""
        if self._client_id is None or self._td is None or self._loop is None:
            raise RuntimeError("TdlibBackend is not started. Call 'await backend.start()' first.")

        extra = uuid.uuid4().hex
        req = dict(payload)
        req["@extra"] = extra

        fut: asyncio.Future[dict[str, Any]] = self._loop.create_future()
        self._pending[extra] = fut
        try:
            raw = json.dumps(req, ensure_ascii=False).encode("utf-8")
            self._td.td_send(self._client_id, raw)
            return await asyncio.wait_for(fut, timeout=timeout)
        except BaseException:
            self._pending.pop(extra, None)
            raise

    async def _send_tdlib_parameters(self) -> None:
        api_id, api_hash = self.settings.require_credentials()
        db_dir = self.settings.tdlib_dir / "db"
        files_dir = self.settings.tdlib_dir / "files"
        db_dir.mkdir(parents=True, exist_ok=True)
        files_dir.mkdir(parents=True, exist_ok=True)

        self._sent_tdlib_params = True
        await self._request(
            {
                "@type": "setTdlibParameters",
                "use_test_dc": False,
                "database_directory": str(db_dir),
                "files_directory": str(files_dir),
                "database_encryption_key": "",
                "use_file_database": True,
                "use_chat_info_database": True,
                "use_message_database": True,
                "use_secret_chats": False,
                "api_id": api_id,
                "api_hash": api_hash,
                "system_language_code": "en",
                "device_model": "MacBook Apple Silicon",
                "system_version": platform.platform(),
                "application_version": __version__,
            }
        )

    async def _next_auth_state(self, *, timeout: float = 120.0) -> dict[str, Any]:
        """Return the next authorization state from the queue, querying TDLib if empty."""
        if self._auth_queue.empty() and self._auth_state is None:
            state = await self._request({"@type": "getAuthorizationState"})
            if isinstance(state, dict) and str(state.get("@type", "")).startswith(
                "authorizationState"
            ):
                self._auth_state = state
                return state
        return await asyncio.wait_for(self._auth_queue.get(), timeout=timeout)

    async def _drive_auth_until_ready(
        self,
        *,
        interactive: bool,
        use_qr: bool = False,
        prompt_phone: AuthPromptCallback | None = None,
        prompt_code: AuthPromptCallback | None = None,
        prompt_password: AuthPromptCallback | None = None,
        on_qr_link: QrCodeCallback | None = None,
    ) -> bool:
        """Drive TDLib authorization state machine until Ready.

        Returns True if the session transitioned through an unauthenticated state.
        """
        if (self._auth_state or {}).get("@type") == "authorizationStateReady":
            return False

        saw_unauthenticated = False
        qr_requested = False

        # If we already have a buffered non-Ready state in _auth_state and queue is empty,
        # seed it once so we don't stall waiting for an update that already arrived.
        pending_state: dict[str, Any] | None = None
        if self._auth_queue.empty() and self._auth_state is not None:
            pending_state = self._auth_state

        while True:
            if pending_state is not None:
                state = pending_state
                pending_state = None
            else:
                state = await self._next_auth_state(timeout=300.0 if interactive else 30.0)

            state_type = str(state.get("@type") or "")

            if state_type == "authorizationStateReady":
                return saw_unauthenticated

            if state_type == "authorizationStateWaitTdlibParameters":
                if not self._sent_tdlib_params:
                    await self._send_tdlib_parameters()
                continue

            if state_type in _UNAUTHENTICATED_STATES:
                saw_unauthenticated = True
                if not interactive:
                    raise RuntimeError(
                        "TDLib session is not authorized. Run 'tgdl auth --backend tdlib' first."
                    )

            if state_type == "authorizationStateWaitPhoneNumber":
                if use_qr:
                    if not qr_requested:
                        qr_requested = True
                        await self._request(
                            {"@type": "requestQrCodeAuthentication", "other_user_ids": []}
                        )
                else:
                    if prompt_phone is None:
                        raise RuntimeError(
                            "Phone number required for TDLib login, but prompt_phone was not provided."
                        )
                    phone = str(
                        await _invoke_callback(
                            prompt_phone,
                            "Enter phone number (with country code, e.g. +1...): ",
                        )
                    ).strip()
                    await self._request(
                        {
                            "@type": "setAuthenticationPhoneNumber",
                            "phone_number": phone,
                        }
                    )
                continue

            if state_type == "authorizationStateWaitOtherDeviceConfirmation":
                link = str(state.get("link") or "")
                if on_qr_link is not None and link:
                    await _invoke_callback(on_qr_link, link)
                continue

            if state_type == "authorizationStateWaitCode":
                if prompt_code is None:
                    raise RuntimeError(
                        "Authentication code required, but prompt_code was not provided."
                    )
                code = str(
                    await _invoke_callback(prompt_code, "Enter Telegram login code: ")
                ).strip()
                await self._request({"@type": "checkAuthenticationCode", "code": code})
                continue

            if state_type == "authorizationStateWaitPassword":
                if prompt_password is None:
                    raise RuntimeError(
                        "2FA password required, but prompt_password was not provided."
                    )
                hint = str(state.get("password_hint") or "")
                prompt_text = (
                    f"Enter 2FA password (hint: {hint}): " if hint else "Enter 2FA password: "
                )
                password = str(await _invoke_callback(prompt_password, prompt_text))
                await self._request({"@type": "checkAuthenticationPassword", "password": password})
                continue

            if state_type in ("authorizationStateClosing", "authorizationStateLoggingOut"):
                continue

            if state_type == "authorizationStateClosed":
                raise RuntimeError("TDLib client closed during authorization.")

            raise RuntimeError(f"Unsupported TDLib authorization state: {state_type!r}")

    async def _restart_client_for_premium(self) -> None:
        """Close TDLib and spawn a fresh client_id so 8-session / 16 MiB Premium mode activates."""
        td = self._ensure_tdjson()

        await self._close_current_client(timeout=10.0)
        self._reset_client_state()
        self._client_id = int(td.td_create_client_id())
        self._apply_startup_options()

        await self._drive_auth_until_ready(interactive=False)
        self._restarted_for_premium = True

    async def authorize(
        self,
        *,
        use_qr: bool = False,
        prompt_phone: AuthPromptCallback | None = None,
        prompt_code: AuthPromptCallback | None = None,
        prompt_password: AuthPromptCallback | None = None,
        on_qr_link: QrCodeCallback | None = None,
    ) -> AccountStatus:
        """Ensure TDLib is authorized, handling phone/QR/code/2FA and Premium auto-restart."""
        if not self._started:
            await self.start()

        saw_unauthenticated = await self._drive_auth_until_ready(
            interactive=True,
            use_qr=use_qr,
            prompt_phone=prompt_phone,
            prompt_code=prompt_code,
            prompt_password=prompt_password,
            on_qr_link=on_qr_link,
        )

        me = await self._request({"@type": "getMe"})
        is_premium = bool(me.get("is_premium", False))
        self._is_premium = is_premium

        if saw_unauthenticated and is_premium and self.settings.tdlib_auto_restart_premium:
            logger.info(
                "Fresh Premium login detected; restarting TDLib client once to activate "
                "8 download sessions and 16 MiB window."
            )
            await self._restart_client_for_premium()

        return await self.whoami()

    async def _get_engine_version(self) -> str:
        try:
            opt = await self._request({"@type": "getOption", "name": "version"})
            val = _parse_option_value(opt)
            if isinstance(val, str) and val:
                self._version = val
                return val
        except (TdlibError, TimeoutError, RuntimeError):
            pass
        return self._version or ""

    async def _ensure_ready(self) -> None:
        """Ensure client is started and Ready without prompting interactively."""
        if not self._started:
            await self.start()
        if (self._auth_state or {}).get("@type") == "authorizationStateReady":
            return
        await self._drive_auth_until_ready(interactive=False)

    async def whoami(self) -> AccountStatus:
        """Query `getMe` and `getOption('version')` and return current AccountStatus."""
        if not self._started:
            await self.start()

        # If not yet Ready, try advancing WaitTdlibParameters non-interactively so an
        # already-persisted TDLib database transitions to Ready without prompting.
        if (self._auth_state or {}).get("@type") != "authorizationStateReady":
            if self._auth_state is None and self._auth_queue.empty():
                # Either fresh real TDLib (WaitTdlibParameters) or direct mock ready for getMe.
                try:
                    auth = await self._request({"@type": "getAuthorizationState"})
                    if isinstance(auth, dict) and str(auth.get("@type", "")).startswith(
                        "authorizationState"
                    ):
                        self._auth_state = auth
                except TdlibError:
                    pass

            if (self._auth_state or {}).get("@type") == "authorizationStateWaitTdlibParameters":
                try:
                    await self._drive_auth_until_ready(interactive=False)
                except RuntimeError:
                    version = await self._get_engine_version()
                    return AccountStatus(
                        backend=self.name,
                        authorized=False,
                        engine_version=version,
                        extra={
                            "download_sessions": 2,
                            "window_mib": 2,
                            "restarted_for_premium": self._restarted_for_premium,
                        },
                    )
            elif (self._auth_state or {}).get("@type") in _UNAUTHENTICATED_STATES:
                version = await self._get_engine_version()
                return AccountStatus(
                    backend=self.name,
                    authorized=False,
                    engine_version=version,
                    extra={
                        "download_sessions": 2,
                        "window_mib": 2,
                        "restarted_for_premium": self._restarted_for_premium,
                    },
                )

        version = await self._get_engine_version()
        try:
            me = await self._request({"@type": "getMe"})
        except TdlibError:
            return AccountStatus(
                backend=self.name,
                authorized=False,
                engine_version=version,
                extra={
                    "download_sessions": 2,
                    "window_mib": 2,
                    "restarted_for_premium": self._restarted_for_premium,
                },
            )

        is_premium = bool(me.get("is_premium", False))
        self._is_premium = is_premium
        dc_id_raw = self._options.get("my_dc_id")
        dc_id = int(dc_id_raw) if isinstance(dc_id_raw, int) else None

        return AccountStatus(
            backend=self.name,
            authorized=True,
            user_id=int(me["id"]) if "id" in me else None,
            username=_extract_username(me),
            full_name=_extract_full_name(me),
            is_premium=is_premium,
            dc_id=dc_id,
            engine_version=version,
            extra={
                "download_sessions": 8 if is_premium else 2,
                "window_mib": 16 if is_premium else 2,
                "restarted_for_premium": self._restarted_for_premium,
            },
        )

    async def list_saved_media(self, limit: int = 20) -> list[MediaItem]:
        """List recent downloadable media messages from Saved Messages ('me')."""
        return await self.list_chat_media("me", limit=limit)

    async def list_chats(self, limit: int = 50) -> list[ChatSummary]:
        """List recent Telegram chats, channels, and groups via TDLib `getChats`."""
        await self._ensure_ready()
        me = await self._request({"@type": "getMe"})
        me_id = int(me["id"])
        chats: list[ChatSummary] = [
            ChatSummary(
                id=me_id,
                title="Saved Messages",
                chat_ref="me",
                username=_extract_username(me),
                chat_type="saved",
                is_forum=False,
            )
        ]
        seen_ids: set[int] = {me_id}

        resp = await self._request(
            {
                "@type": "getChats",
                "chat_list": {"@type": "chatListMain"},
                "limit": max(1, limit),
            }
        )
        for raw_cid in resp.get("chat_ids") or []:
            cid = int(raw_cid)
            if cid in seen_ids:
                continue
            seen_ids.add(cid)
            try:
                info = await self._request({"@type": "getChat", "chat_id": cid})
            except TdlibError:
                continue
            title = str(info.get("title") or cid)
            ctype_obj = info.get("type") or {}
            tname = str(ctype_obj.get("@type") or "")
            is_forum = False
            ctype = "chat"
            if tname == "chatTypeSupergroup":
                ctype = "channel" if ctype_obj.get("is_channel") else "supergroup"
                is_forum = bool(ctype_obj.get("is_forum", False))
            elif tname == "chatTypeBasicGroup":
                ctype = "group"
            elif tname == "chatTypePrivate":
                ctype = "private"
            chats.append(
                ChatSummary(
                    id=cid,
                    title=title,
                    chat_ref=cid,
                    username=None,
                    chat_type=ctype,
                    is_forum=is_forum,
                )
            )
            if len(chats) >= limit + 1:
                break
        return chats

    async def _resolve_chat_ref(self, chat_ref: str | int) -> tuple[int, str, int | None, str]:
        """Resolve a chat reference into ``(chat_id, prefix, url_topic_id, chat_label)``."""
        if isinstance(chat_ref, int):
            return chat_ref, str(chat_ref), None, str(chat_ref)
        raw_ref = chat_ref.strip().split("?", 1)[0].rstrip("/")
        low = raw_ref.lower()
        if low in ("me", "saved"):
            me = await self._request({"@type": "getMe"})
            me_id = int(me["id"])
            self._is_premium = bool(me.get("is_premium", False))
            chat = await self._request(
                {"@type": "createPrivateChat", "user_id": me_id, "force": False}
            )
            return int(chat["id"]), "me", None, "saved"
        if raw_ref.startswith(("https://t.me/c/", "http://t.me/c/", "t.me/c/")):
            parts = raw_ref.split("/c/", 1)[1].split("/")
            cid = int(f"-100{parts[0]}")
            url_topic_id = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
            return cid, str(cid), url_topic_id, str(cid)
        if raw_ref.startswith(("https://t.me/", "http://t.me/", "t.me/")):
            parts = raw_ref.split("t.me/", 1)[1].split("/")
            uname = parts[0].lstrip("@")
            url_topic_id = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
            chat = await self._request({"@type": "searchPublicChat", "username": uname})
            return int(chat["id"]), f"@{uname}", url_topic_id, uname
        if raw_ref.lstrip("-").isdigit():
            cid = int(raw_ref)
            return cid, str(cid), None, str(cid)
        uname = raw_ref.lstrip("@")
        chat = await self._request({"@type": "searchPublicChat", "username": uname})
        return int(chat["id"]), f"@{uname}", None, uname

    async def _resolve_chat_id(self, chat_ref: str | int) -> tuple[int, str]:
        """Resolve a chat reference ('me', '@username', t.me link, or numeric id) to (chat_id, prefix)."""
        chat_id, prefix, _, _ = await self._resolve_chat_ref(chat_ref)
        return chat_id, prefix

    async def _list_forum_topics_by_chat_id(self, chat_id: int) -> list[ForumTopicInfo]:
        """Paginate TDLib ``getForumTopics`` for an already-resolved *chat_id*."""
        topics_by_id: dict[int, ForumTopicInfo] = {}
        offset_date = 0
        offset_message_id = 0
        offset_thread_id = 0
        offset_forum_topic_id = 0

        for _ in range(50):
            resp = await self._request(
                {
                    "@type": "getForumTopics",
                    "chat_id": chat_id,
                    "query": "",
                    "offset_date": offset_date,
                    "offset_message_id": offset_message_id,
                    "offset_message_thread_id": offset_thread_id,
                    "offset_forum_topic_id": offset_forum_topic_id,
                    "limit": 100,
                }
            )
            raw_topics = resp.get("topics") or []
            if not raw_topics:
                break

            for raw_topic in raw_topics:
                if not isinstance(raw_topic, dict):
                    continue
                info = (
                    raw_topic.get("info") if isinstance(raw_topic.get("info"), dict) else raw_topic
                )
                raw_forum_id = info.get("forum_topic_id")
                raw_thread_id = info.get("message_thread_id") or raw_topic.get("message_thread_id")
                if raw_forum_id is not None and int(raw_forum_id) > 0:
                    tid = int(raw_forum_id)
                elif raw_thread_id is not None and int(raw_thread_id) > 0:
                    tid = _tdlib_to_api_msg_id(int(raw_thread_id))
                else:
                    raw_id = info.get("id") or raw_topic.get("id") or 0
                    tid = _tdlib_to_api_msg_id(int(raw_id)) if int(raw_id) > 0 else 0

                if tid <= 0:
                    continue

                name = (
                    str(
                        info.get("name") or raw_topic.get("name") or info.get("title") or ""
                    ).strip()
                    or f"Topic {tid}"
                )
                unread_count = int(
                    raw_topic.get("unread_count")
                    if raw_topic.get("unread_count") is not None
                    else (info.get("unread_count") or 0)
                )
                is_closed = bool(
                    info.get("is_closed")
                    if info.get("is_closed") is not None
                    else raw_topic.get("is_closed", False)
                )
                is_pinned = bool(
                    raw_topic.get("is_pinned")
                    if raw_topic.get("is_pinned") is not None
                    else info.get("is_pinned", False)
                )
                topics_by_id[tid] = ForumTopicInfo(
                    id=tid,
                    name=name,
                    unread_count=unread_count,
                    is_closed=is_closed,
                    is_pinned=is_pinned,
                )

            next_date = int(resp.get("next_offset_date") or 0)
            next_msg = int(resp.get("next_offset_message_id") or 0)
            next_thread = int(resp.get("next_offset_message_thread_id") or 0)
            next_forum = int(resp.get("next_offset_forum_topic_id") or 0)
            next_cursor = (next_date, next_msg, next_thread, next_forum)
            cur_cursor = (offset_date, offset_message_id, offset_thread_id, offset_forum_topic_id)
            if next_cursor == (0, 0, 0, 0) or next_cursor == cur_cursor:
                break
            offset_date, offset_message_id, offset_thread_id, offset_forum_topic_id = next_cursor

        topics = list(topics_by_id.values())
        topics.sort(key=lambda t: (not t.is_pinned, -t.id))
        return topics

    async def list_forum_topics(self, chat_ref: str | int) -> list[ForumTopicInfo]:
        """List all Forum Topics in a Telegram supergroup, sorted pinned-first then newest/ID."""
        await self._ensure_ready()
        chat_id, _, _, _ = await self._resolve_chat_ref(chat_ref)
        return await self._list_forum_topics_by_chat_id(chat_id)

    async def _resolve_topic_for_chat_id(
        self,
        chat_id: int,
        topic: str | int,
    ) -> tuple[int, str | None]:
        """Resolve a forum topic name or numeric ID to ``(api_topic_id, topic_name_or_none)``."""
        if isinstance(topic, int):
            return topic, None
        cleaned = topic.strip()
        if cleaned.isdigit():
            return int(cleaned), None

        needle = cleaned.lower()
        all_topics = await self._list_forum_topics_by_chat_id(chat_id)
        exact_matches = [t for t in all_topics if t.name.lower() == needle]
        partial_matches = [t for t in all_topics if needle in t.name.lower()]

        if len(exact_matches) == 1:
            return exact_matches[0].id, exact_matches[0].name
        if len(exact_matches) > 1:
            choices = ", ".join(f"{t.name!r} (id={t.id})" for t in exact_matches)
            raise ValueError(
                f"Multiple topics named {topic!r} found: {choices}. Pass the numeric topic ID."
            )
        if len(partial_matches) == 1:
            return partial_matches[0].id, partial_matches[0].name
        if len(partial_matches) > 1:
            choices = ", ".join(f"{t.name!r} (id={t.id})" for t in partial_matches)
            raise ValueError(
                f"Topic {topic!r} matched multiple topics: {choices}. Pass the exact name or numeric ID."
            )
        available = ", ".join(f"{t.name!r} (id={t.id})" for t in all_topics[:25])
        raise ValueError(
            f"Forum topic {topic!r} not found in {chat_id!r}. "
            f"Available topics: {available or '(none)'}"
        )

    async def list_chat_media(
        self,
        chat_ref: str | int,
        *,
        topic: str | int | None = None,
        min_id: int | None = None,
        max_id: int | None = None,
        limit: int | None = None,
        media_types: set[str] | None = None,
        media_filter: MediaFilter | None = None,
        on_page: Callable[[list[MediaItem]], None] | None = None,
    ) -> list[MediaItem]:
        """Page through downloadable media messages in a chat or forum topic."""
        await self._ensure_ready()
        chat_id, prefix, url_topic_id, chat_label = await self._resolve_chat_ref(chat_ref)
        normalized_types = {t.strip().lower() for t in media_types} if media_types else None
        has_active_filter = bool(media_filter and media_filter.is_active)

        resolved_topic_id: int | None = None
        topic_label: str | None = None
        if topic is not None:
            resolved_topic_id, resolved_topic_name = await self._resolve_topic_for_chat_id(
                chat_id, topic
            )
            topic_label = resolved_topic_name or f"topic_{resolved_topic_id}"
        elif url_topic_id is not None:
            resolved_topic_id = url_topic_id
            topic_label = f"topic_{resolved_topic_id}"

        source_label = _build_source_label(chat_label, topic_label)

        td_thread_id: int | None = None
        if resolved_topic_id is not None:
            td_thread_id = (
                resolved_topic_id << _TDLIB_MSG_ID_SHIFT
                if resolved_topic_id < _TDLIB_MSG_ID_UNIT
                else resolved_topic_id
            )

        items: list[MediaItem] = []
        page_buf: list[MediaItem] = []
        seen_td_ids: set[int] = set()
        from_message_id = (
            ((max_id + 1) << _TDLIB_MSG_ID_SHIFT)
            if (max_id is not None and max_id > 0 and max_id < _TDLIB_MSG_ID_UNIT)
            else 0
        )
        max_pages = (
            10
            if (
                limit is not None
                and limit <= 50
                and min_id is None
                and normalized_types is None
                and not has_active_filter
            )
            else 1000
        )

        try:
            for page_idx in range(max_pages):
                if limit is not None and len(items) >= limit:
                    break

                page_limit = 100 if limit is None else min(max(limit * 2, 50), 100)
                if td_thread_id is not None:
                    try:
                        resp = await self._request(
                            {
                                "@type": "getMessageThreadHistory",
                                "chat_id": chat_id,
                                "message_id": td_thread_id,
                                "from_message_id": from_message_id,
                                "offset": 0,
                                "limit": page_limit,
                            }
                        )
                    except TdlibError:
                        if (
                            page_idx == 0
                            and resolved_topic_id is not None
                            and td_thread_id != resolved_topic_id
                        ):
                            td_thread_id = resolved_topic_id
                            resp = await self._request(
                                {
                                    "@type": "getMessageThreadHistory",
                                    "chat_id": chat_id,
                                    "message_id": td_thread_id,
                                    "from_message_id": from_message_id,
                                    "offset": 0,
                                    "limit": page_limit,
                                }
                            )
                        else:
                            raise
                else:
                    resp = await self._request(
                        {
                            "@type": "getChatHistory",
                            "chat_id": chat_id,
                            "from_message_id": from_message_id,
                            "offset": 0,
                            "limit": page_limit,
                            "only_local": False,
                        }
                    )

                messages = resp.get("messages") or []
                if not messages:
                    break

                last_id = from_message_id
                reached_stop = False
                for msg in messages:
                    td_msg_id = int(msg.get("id", 0))
                    if td_msg_id in seen_td_ids:
                        continue
                    seen_td_ids.add(td_msg_id)
                    last_id = td_msg_id

                    api_msg_id = _tdlib_to_api_msg_id(td_msg_id)
                    if max_id is not None and api_msg_id > max_id:
                        continue
                    if min_id is not None and api_msg_id < min_id:
                        reached_stop = True
                        break

                    raw_date = msg.get("date")
                    msg_ts = (
                        float(raw_date)
                        if isinstance(raw_date, (int, float)) and raw_date > 0
                        else None
                    )
                    if (
                        media_filter is not None
                        and media_filter.after is not None
                        and msg_ts is not None
                        and msg_ts < media_filter.after
                    ):
                        reached_stop = True
                        break

                    media = _extract_media_from_message(msg)
                    if media is None:
                        continue
                    if normalized_types and media.media_type.lower() not in normalized_types:
                        continue

                    raw_album = msg.get("media_album_id")
                    media_group_id = str(raw_album) if raw_album not in (None, "", 0, "0") else None

                    item = MediaItem(
                        chat_id=chat_id,
                        message_id=api_msg_id,
                        file_name=media.file_name,
                        file_size=media.file_size,
                        mime_type=media.mime_type,
                        media_type=media.media_type,
                        caption=media.caption,
                        link_hint=f"{prefix}:{api_msg_id}",
                        date=msg_ts,
                        source_label=source_label,
                        media_group_id=media_group_id,
                    )
                    if media_filter is not None and not media_filter.matches(item):
                        continue

                    items.append(item)
                    if on_page is not None:
                        page_buf.append(item)
                        if len(page_buf) >= _SCAN_PAGE_FLUSH_SIZE:
                            batch = list(page_buf)
                            page_buf.clear()
                            on_page(batch)

                    if limit is not None and len(items) >= limit:
                        break

                if reached_stop or last_id == from_message_id or last_id == 0:
                    break
                from_message_id = last_id
        finally:
            if on_page is not None and page_buf:
                batch = list(page_buf)
                page_buf.clear()
                on_page(batch)

        return items

    async def expand_media_group(self, target: DownloadTarget) -> list[DownloadTarget]:
        """Expand an album/media-group target into all sibling message targets sorted by ID."""
        await self._ensure_ready()
        msg = await self._resolve_message(target)
        raw_album = msg.get("media_album_id")
        if raw_album in (None, "", 0, "0"):
            return [target]

        album_id = str(raw_album)
        chat_id = int(msg.get("chat_id") or 0)
        td_msg_id = int(msg.get("id") or 0)
        if chat_id == 0 or td_msg_id == 0:
            return [target]

        try:
            resp = await self._request(
                {
                    "@type": "getChatHistory",
                    "chat_id": chat_id,
                    "from_message_id": td_msg_id,
                    "offset": -10,
                    "limit": 20,
                    "only_local": False,
                }
            )
        except TdlibError:
            return [target]

        candidates: list[dict[str, Any]] = [msg]
        candidates.extend(m for m in (resp.get("messages") or []) if isinstance(m, dict))
        msg_ids = sorted(
            {
                _tdlib_to_api_msg_id(int(m["id"]))
                for m in candidates
                if str(m.get("media_album_id") or "") == album_id and int(m.get("id") or 0) > 0
            }
        )
        if len(msg_ids) <= 1:
            return [target]

        return [_target_for_sibling_message(target, mid) for mid in msg_ids]

    async def _get_message_with_id_conversion(self, chat_id: int, msg_id: int) -> dict[str, Any]:
        """Fetch a TDLib message, converting API msg_id via `<< 20` with raw fallback."""
        if msg_id < _TDLIB_MSG_ID_UNIT:
            shifted = msg_id << _TDLIB_MSG_ID_SHIFT
            try:
                return await self._request(
                    {
                        "@type": "getMessage",
                        "chat_id": chat_id,
                        "message_id": shifted,
                    }
                )
            except TdlibError:
                return await self._request(
                    {
                        "@type": "getMessage",
                        "chat_id": chat_id,
                        "message_id": msg_id,
                    }
                )
        return await self._request(
            {
                "@type": "getMessage",
                "chat_id": chat_id,
                "message_id": msg_id,
            }
        )

    async def _resolve_message(self, target: DownloadTarget) -> dict[str, Any]:
        """Resolve a parsed DownloadTarget to its TDLib `message` object."""
        if target.kind == "public_link":
            url = f"https://t.me/{target.username}/{target.message_id}"
            info = await self._request({"@type": "getMessageLinkInfo", "url": url})
            msg = info.get("message")
            if isinstance(msg, dict):
                return msg
            chat_id = int(info.get("chat_id") or 0)
            if chat_id:
                return await self._get_message_with_id_conversion(chat_id, target.message_id)
            raise TdlibError(404, f"Message not accessible for public link: {url}")

        if target.kind == "private_link":
            url = f"https://t.me/c/{target.channel_id}/{target.message_id}"
            info = await self._request({"@type": "getMessageLinkInfo", "url": url})
            msg = info.get("message")
            if isinstance(msg, dict):
                return msg
            chat_id = int(info.get("chat_id") or target.chat_ref or 0)
            if chat_id:
                return await self._get_message_with_id_conversion(chat_id, target.message_id)
            raise TdlibError(404, f"Message not accessible for private link: {url}")

        if target.kind == "saved_messages":
            me = await self._request({"@type": "getMe"})
            me_id = int(me["id"])
            self._is_premium = bool(me.get("is_premium", False))
            chat = await self._request(
                {
                    "@type": "createPrivateChat",
                    "user_id": me_id,
                    "force": False,
                }
            )
            chat_id = int(chat["id"])
            return await self._get_message_with_id_conversion(chat_id, target.message_id)

        if target.kind == "chat_message":
            if target.chat_ref is None:
                raise ValueError(f"Missing chat_ref for chat_message target: {target.raw!r}")
            chat_id = int(target.chat_ref)
            return await self._get_message_with_id_conversion(chat_id, target.message_id)

        raise ValueError(f"Unsupported DownloadTarget kind: {target.kind!r}")

    async def download(
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        no_cache: bool = False,
    ) -> DownloadResult:
        """Download media from a resolved Telegram message via TDLib's C++ engine."""
        await self._ensure_ready()

        if self._is_premium is None:
            try:
                me = await self._request({"@type": "getMe"})
                self._is_premium = bool(me.get("is_premium", False))
            except TdlibError:
                self._is_premium = False

        msg = await self._resolve_message(target)
        media = _extract_media_from_message(msg)
        if media is None:
            raise ValueError(f"Message {target.raw!r} does not contain downloadable media.")

        file_obj = media.file
        file_id = int(file_obj["id"])
        expected_total = media.file_size
        out_dir = Path(output_dir)
        resolved_filename = self.destination_claims.claim(
            out_dir,
            _sanitize_filename(filename or media.file_name),
            target,
            explicit_name=bool(filename),
        ).name

        latest = self._latest_files.get(file_id, file_obj)
        latest_local = latest.get("local") or {}
        if no_cache and (
            bool(latest_local.get("is_downloading_completed", False))
            or int(latest_local.get("downloaded_size", 0)) > 0
        ):
            await self._request({"@type": "deleteFile", "file_id": file_id})
            self._latest_files.pop(file_id, None)

        is_premium = bool(self._is_premium)
        connections = 8 if is_premium else 2
        window_bytes = (16 if is_premium else 2) * 1024 * 1024
        part_size = _tdlib_part_size(expected_total)
        in_flight_requests = max(1, window_bytes // part_size)

        stall_timeout = float(self.settings.tdlib_stall_timeout)
        max_stalls = int(self.settings.tdlib_max_stalls)
        retries = 0
        ref_retries = 0
        stall_count = 0

        start_time = time.monotonic()
        last_progress_time = start_time
        last_downloaded_bytes = 0
        samples: deque[tuple[float, int]] = deque([(start_time, 0)])
        peak_bps = 0.0
        final_file: dict[str, Any] = file_obj
        completed = False
        downloaded = 0
        total = expected_total
        local_path = ""

        active_file_id: int | None = None
        file_queue: asyncio.Queue[dict[str, Any]] | None = None

        def _unsubscribe_queue() -> None:
            nonlocal active_file_id, file_queue
            if active_file_id is not None and file_queue is not None:
                queues = self._file_queues.get(active_file_id)
                if queues and file_queue in queues:
                    queues.remove(file_queue)
                    if not queues:
                        self._file_queues.pop(active_file_id, None)
            active_file_id = None
            file_queue = None

        def _subscribe_queue(fid: int) -> asyncio.Queue[dict[str, Any]]:
            nonlocal active_file_id, file_queue
            _unsubscribe_queue()
            q: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
            self._file_queues.setdefault(fid, []).append(q)
            active_file_id = fid
            file_queue = q
            return q

        def _emit_progress(
            update: dict[str, Any],
            *,
            status_note: str | None = None,
        ) -> tuple[bool, bool | None, int, int, str]:
            nonlocal peak_bps
            local = update.get("local") or {}
            dl = int(local.get("downloaded_size", 0))
            tot = int(update.get("size") or update.get("expected_size") or expected_total or 0)
            is_completed = bool(local.get("is_downloading_completed", False))
            is_active = local.get("is_downloading_active")
            path_str = str(local.get("path") or "")

            effective_downloaded = max(dl, tot) if is_completed else dl
            effective_total = max(tot, effective_downloaded)

            now = time.monotonic()
            samples.append((now, effective_downloaded))
            while len(samples) > 2 and (now - samples[1][0]) >= _PROGRESS_WINDOW_SECONDS:
                samples.popleft()

            win_dt = max(now - samples[0][0], 1e-6)
            win_bytes = max(0, effective_downloaded - samples[0][1])
            instant_bps = win_bytes / win_dt

            elapsed = max(now - start_time, 1e-6)
            average_bps = effective_downloaded / elapsed
            peak_bps = max(peak_bps, instant_bps, average_bps)

            healthy = 0 if self._connection_state in _DISCONNECTED_STATES else connections
            note = status_note if status_note is not None else self._connection_status_note()

            if on_progress is not None:
                on_progress(
                    ProgressEvent(
                        downloaded_bytes=effective_downloaded,
                        total_bytes=effective_total,
                        elapsed_seconds=elapsed,
                        instant_bps=instant_bps,
                        average_bps=average_bps,
                        peak_bps=peak_bps,
                        active_connections=connections,
                        in_flight_requests=in_flight_requests,
                        dc_id=None,
                        is_media_dc=True,
                        is_cdn=False,
                        file_name=resolved_filename,
                        healthy_connections=healthy,
                        retries=retries,
                        status_note=note,
                    )
                )

            return is_completed, is_active, effective_downloaded, effective_total, path_str

        async def _refresh_file_reference(reason_note: str) -> asyncio.Queue[dict[str, Any]]:
            nonlocal file_id, expected_total, final_file, last_progress_time, retries, ref_retries
            ref_retries += 1
            retries += 1
            _emit_progress(final_file, status_note=reason_note)
            _unsubscribe_queue()

            fresh_msg = await self._resolve_message(target)
            fresh_media = _extract_media_from_message(fresh_msg)
            if fresh_media is None:
                raise ValueError(f"Message {target.raw!r} does not contain downloadable media.")

            file_id = int(fresh_media.file["id"])
            expected_total = max(expected_total, fresh_media.file_size)
            final_file = fresh_media.file
            last_progress_time = time.monotonic()
            return _subscribe_queue(file_id)

        try:
            q = _subscribe_queue(file_id)

            while not completed:
                try:
                    initial = await self._request(
                        {
                            "@type": "downloadFile",
                            "file_id": file_id,
                            "priority": 32,
                            "offset": 0,
                            "limit": 0,
                            "synchronous": False,
                        }
                    )
                except TdlibError as exc:
                    if _is_stale_file_error(exc) and ref_retries < _MAX_REF_RETRIES:
                        q = await _refresh_file_reference(
                            "Stale file reference; refreshing message..."
                        )
                        continue
                    raise

                final_file = initial
                completed, active, downloaded, total, local_path = _emit_progress(initial)
                if downloaded > last_downloaded_bytes:
                    last_downloaded_bytes = downloaded
                    last_progress_time = time.monotonic()
                    stall_count = 0
                saw_active = active is True
                needs_ref_refresh = False

                while not completed:
                    idle_s = time.monotonic() - last_progress_time
                    remaining_to_stall = max(0.01, stall_timeout - idle_s)
                    wait_timeout = min(_HEARTBEAT_INTERVAL_SECONDS, remaining_to_stall)

                    try:
                        update = await asyncio.wait_for(q.get(), timeout=wait_timeout)
                    except TimeoutError:
                        now = time.monotonic()
                        idle_s = now - last_progress_time
                        if idle_s >= stall_timeout:
                            if stall_count >= max_stalls:
                                raise TdlibError(
                                    408,
                                    f"TDLib download stalled for {idle_s:.1f}s "
                                    f"after {stall_count} recovery attempt(s).",
                                ) from None
                            stall_count += 1
                            retries += 1
                            _emit_progress(
                                final_file,
                                status_note="Stall detected; restarting TDLib download...",
                            )
                            try:
                                await self._request(
                                    {
                                        "@type": "cancelDownloadFile",
                                        "file_id": file_id,
                                        "only_if_pending": False,
                                    },
                                    timeout=5.0,
                                )
                            except (TdlibError, TimeoutError, RuntimeError):
                                pass

                            while not q.empty():
                                try:
                                    q.get_nowait()
                                except asyncio.QueueEmpty:
                                    break

                            try:
                                restarted = await self._request(
                                    {
                                        "@type": "downloadFile",
                                        "file_id": file_id,
                                        "priority": 32,
                                        "offset": 0,
                                        "limit": 0,
                                        "synchronous": False,
                                    }
                                )
                            except TdlibError as exc:
                                if _is_stale_file_error(exc) and ref_retries < _MAX_REF_RETRIES:
                                    q = await _refresh_file_reference(
                                        "Stale file reference; refreshing message..."
                                    )
                                    needs_ref_refresh = True
                                    break
                                raise

                            final_file = restarted
                            last_progress_time = time.monotonic()
                            completed, active, downloaded, total, local_path = _emit_progress(
                                restarted
                            )
                            if downloaded > last_downloaded_bytes:
                                last_downloaded_bytes = downloaded
                                stall_count = 0
                            saw_active = active is True
                            continue

                        _emit_progress(final_file)
                        continue

                    final_file = update
                    completed, active, downloaded, total, local_path = _emit_progress(update)
                    if downloaded > last_downloaded_bytes:
                        last_downloaded_bytes = downloaded
                        last_progress_time = time.monotonic()
                        stall_count = 0

                    if active is True:
                        saw_active = True
                    elif active is False and not completed and saw_active:
                        if ref_retries < _MAX_REF_RETRIES:
                            q = await _refresh_file_reference(
                                "Download interrupted; refreshing file reference..."
                            )
                            needs_ref_refresh = True
                            break
                        raise TdlibError(
                            0,
                            f"TDLib stopped downloading file {file_id} before completion.",
                        )

                if needs_ref_refresh:
                    continue
        except asyncio.CancelledError:
            try:
                await self._request(
                    {
                        "@type": "cancelDownloadFile",
                        "file_id": file_id,
                        "only_if_pending": False,
                    },
                    timeout=2.0,
                )
            except Exception:
                pass
            raise
        finally:
            _unsubscribe_queue()

        # Stop network download timer immediately upon completion (before disk finalization)
        network_elapsed = max(time.monotonic() - start_time, 1e-6)

        if not local_path:
            local_path = str((final_file.get("local") or {}).get("path") or "")

        src_path = Path(local_path)
        if not local_path or not src_path.is_file():
            raise FileNotFoundError(
                f"TDLib reported download completion for file {file_id}, "
                f"but local file was not found at: {local_path!r}"
            )

        out_dir.mkdir(parents=True, exist_ok=True)
        dest_path = _resolve_output_path(out_dir, resolved_filename, overwrite=overwrite)

        finalize_start = time.monotonic()
        finalize_method = await asyncio.to_thread(
            _materialize_output_file,
            src_path,
            dest_path,
            no_cache=no_cache,
        )
        finalize_seconds = max(time.monotonic() - finalize_start, 0.0)

        if no_cache and finalize_method != "same_path":
            self._latest_files.pop(file_id, None)
            self._send_no_wait({"@type": "deleteFile", "file_id": file_id})

        final_size = dest_path.stat().st_size if dest_path.exists() else max(downloaded, total)
        average_bps = final_size / network_elapsed
        peak_bps = max(peak_bps, average_bps)
        final_part_size = _tdlib_part_size(final_size)
        final_in_flight = max(1, window_bytes // final_part_size)
        final_pipeline = max(1, final_in_flight // connections)

        return DownloadResult(
            backend=self.name,
            file_path=dest_path,
            file_name=dest_path.name,
            total_bytes=final_size,
            elapsed_seconds=network_elapsed,
            average_bps=average_bps,
            peak_bps=peak_bps,
            is_premium=is_premium,
            dc_id=None,
            is_media_dc=True,
            is_cdn=False,
            connections=connections,
            pipeline_depth=final_pipeline,
            chunk_size=final_part_size,
            flood_waits=0,
            retries=retries,
            restarted_for_premium=self._restarted_for_premium,
            finalize_seconds=finalize_seconds,
            extra={
                "file_id": file_id,
                "window_mib": 16 if is_premium else 2,
                "tdlib_version": self._version or "",
                "no_cache": no_cache,
                "finalize_method": finalize_method,
            },
        )
