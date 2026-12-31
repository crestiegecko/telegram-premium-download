"""Custom high-speed multi-connection pipelined ``media_only`` MTProto backend.

Built atop Kurigram (``pyrogram`` 2.2.x) + ``kuricrypt`` (Rust hardware AES-NI /
ARMv8-CE, GIL-released) + lock-safe Obfuscated2 ``FastTCPAbridgedO`` +
``DownloadSession`` + dynamic ``HealthySocketPool`` + burst-deduplicated AIMD +
hedged tail execution + crash-safe resumable bounded ``AsyncPwriteWriter``.

Key design points derived from official Telegram client architecture and
offline wire-level diagnosis:
  1. Dynamically resolve ``dcOption.media_only == True`` endpoints from
     ``help.GetConfig`` (avoiding Telegram's ~5 MiB/s regular-DC ceiling).
  2. Share a single authorized DC ``auth_key`` (one-time
     ``auth.ExportAuthorization`` / ``auth.ImportAuthorization`` for foreign DCs)
     across ``N`` parallel TCP ``DownloadSession`` sockets using
     ``FastTCPAbridgedO`` (4 MiB StreamReader, ``readexactly``, ``TCP_NODELAY``,
     2 MiB ``SO_RCVBUF``, macOS ``TCP_KEEPALIVE``, lock-safe AES-256-CTR).
  3. Route chunks dynamically over ``HealthySocketPool`` (least-loaded + EWMA
     latency, immediate quarantine & background socket replacement), paced by
     burst-deduplicated ``AdaptiveWindowController`` (AIMD + pool-wide
     ``FloodWait`` gate) and protected against tail/mid-file stalls by
     ``HedgedChunkExecutor``.
  4. Write chunks directly at exact byte offsets via ``AsyncPwriteWriter`` (2-worker
     dedicated I/O executor, 32 MiB bounded RAM buffer, final-only ``fsync``)
     paired with crash-safe ``ResumeStateStore`` (``.tgdl.state.json``).
  5. Handle ``FileMigrate``, single-flight ``FileReferenceExpired`` refresh,
     ``FloodWait`` / ``FloodPremiumWait`` backoff, and full Telegram CDN
     redirects (``FileCdnRedirect`` -> ``GetCdnFile`` -> ``kuricrypt``
     AES-256-CTR decrypt -> ``GetCdnFileHashes`` SHA-256 verification ->
     ``ReuploadCdnFile``).
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import logging
import math
import mimetypes
import ntpath
import os
import re
import time
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import kuricrypt
import pyrogram
from pyrogram import Client, errors, raw
from pyrogram.file_id import PHOTO_TYPES, FileId, FileType, ThumbnailSource
from pyrogram.qrlogin import QRLogin
from pyrogram.session import Auth, Session
from pyrogram.session.session import SessionState, TransportError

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
from ..protocol import AuthPromptCallback, ProgressCallback, QrCodeCallback
from .destinations import DestinationClaims
from .mtproto_pool import (
    AdaptiveWindowController,
    AimdConfig,
    HealthySocketPool,
    HedgeConfig,
    HedgedChunkExecutor,
    SocketSlot,
    invoke_session_once,
)
from .mtproto_resume import (
    DEFAULT_MAX_BUFFERED_BYTES,
    AsyncPwriteWriter,
    FileFingerprint,
    ResumeStateStore,
    part_path_for,
    pread_exact,
    pwrite_all,
)
from .mtproto_transport import (
    DownloadSession,
    make_fast_protocol_factory,
    silence_pyrogram_transport_logs,
)

log = logging.getLogger(__name__)

MAX_PART_SIZE = 1024 * 1024  # 1 MiB Telegram upload.getFile maximum aligned chunk
DEFAULT_RPC_TIMEOUT = 10.0
DEFAULT_FLOOD_MAX_RETRIES = 12
DEFAULT_CHUNK_MAX_RETRIES = 10
DEFAULT_CDN_REUPLOAD_RETRIES = 4
_SCAN_PAGE_FLUSH_SIZE = 100
_UNSAFE_LABEL_CHARS_RE = re.compile(r'[/\\:*?"<>|\x00-\x1f]+')
_WHITESPACE_RE = re.compile(r"\s+")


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


def _extract_message_timestamp(msg: Any) -> float | None:
    """Extract UTC Unix timestamp float from a Kurigram Message."""
    raw_date = getattr(msg, "date", None)
    if raw_date is None:
        return None
    if isinstance(raw_date, (int, float)):
        return float(raw_date)
    ts_fn = getattr(raw_date, "timestamp", None)
    if callable(ts_fn):
        return float(ts_fn())
    return None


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


def _accepts_kwarg(fn: Any, kwarg: str) -> bool:
    """Return True if *fn* accepts keyword argument *kwarg*."""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return True
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD or param.name == kwarg:
            return True
    return False


def _flood_wait_seconds(exc: BaseException) -> float:
    raw_wait = getattr(exc, "value", None)
    if raw_wait is None:
        raw_wait = getattr(exc, "seconds", 1)
    return max(0.0, float(raw_wait))


async def _call_with_flood_retry(
    coro_factory: Callable[[], Awaitable[Any]],
    *,
    max_retries: int = 6,
    sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> Any:
    """Call *coro_factory()* retrying on Telegram ``FloodWait`` / ``FloodPremiumWait``."""
    attempts = 0
    while True:
        try:
            return await coro_factory()
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            attempts += 1
            if attempts > max_retries:
                raise
            wait_s = _flood_wait_seconds(exc) + 0.5
            log.warning(
                "Telegram FloodWait during API call (attempt %d/%d); sleeping %.1fs",
                attempts,
                max_retries,
                wait_s,
            )
            await sleep_fn(wait_s)


async def _iter_with_flood_retry(
    gen_factory: Callable[[Any], AsyncIterator[Any]],
    *,
    key_fn: Callable[[Any], Any] | None = None,
    cursor_fn: Callable[[Any], Any] | None = None,
    max_retries: int = 6,
    sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> AsyncIterator[Any]:
    """Iterate an async generator with FloodWait recovery and deduplicated resume."""
    attempts = 0
    cursor: Any = None
    seen: set[Any] = set()

    while True:
        gen = gen_factory(cursor)
        try:
            async for item in gen:
                if key_fn is not None:
                    key = key_fn(item)
                    if key in seen:
                        continue
                    seen.add(key)
                if cursor_fn is not None:
                    cursor = cursor_fn(item)
                attempts = 0
                yield item
            return
        except (errors.FloodWait, errors.FloodPremiumWait) as exc:
            attempts += 1
            if attempts > max_retries:
                raise
            wait_s = _flood_wait_seconds(exc) + 0.5
            log.warning(
                "Telegram FloodWait during pagination (attempt %d/%d); sleeping %.1fs",
                attempts,
                max_retries,
                wait_s,
            )
            await sleep_fn(wait_s)


class CdnHashMismatchError(RuntimeError):
    """Raised when a decrypted Telegram CDN chunk fails SHA-256 verification."""


class RpcSession(Protocol):
    """Minimal async MTProto session interface used by ``MediaPoolDownloader``."""

    async def invoke(
        self,
        query: Any,
        retries: int = ...,
        timeout: float = ...,
        sleep_threshold: float = ...,
        retry_delay: float = ...,
    ) -> Any: ...

    async def stop(self) -> None: ...


@dataclass(slots=True)
class SessionPoolHandle:
    """Resolved pool of parallel MTProto sessions bound to a single DC endpoint."""

    dc_id: int
    sessions: list[RpcSession]
    is_media_dc: bool
    is_cdn: bool = False
    server_address: str = ""
    port: int = 443


class SessionProvider(Protocol):
    """Abstract provider of per-DC MTProto session pools (enables clean testing)."""

    async def acquire_pool(
        self,
        dc_id: int,
        connections: int,
        *,
        prefer_media: bool = True,
        is_cdn: bool = False,
    ) -> SessionPoolHandle: ...

    async def get_origin_session(self, dc_id: int) -> RpcSession: ...

    async def release_pool(self, handle: SessionPoolHandle) -> None: ...


@dataclass(slots=True)
class MediaDescriptor:
    """Normalized metadata and MTProto location extracted from a Telegram message."""

    location: raw.base.InputFileLocation
    dc_id: int
    file_size: int
    file_name: str
    mime_type: str = ""
    media_type: str = "document"
    file_id: str = ""


@dataclass(slots=True)
class PoolDownloadMetrics:
    """Metrics returned by ``MediaPoolDownloader.download()``."""

    file_path: Path
    file_name: str
    total_bytes: int
    elapsed_seconds: float
    average_bps: float
    peak_bps: float
    dc_id: int
    is_media_dc: bool
    is_cdn: bool
    connections: int
    pipeline_depth: int
    chunk_size: int
    flood_waits: int
    retries: int
    server_address: str = ""
    resets: int = 0
    hedged_requests: int = 0
    hedged_wins: int = 0
    resumed_bytes: int = 0
    finalize_seconds: float = 0.0


def select_dc_option(
    dc_options: Sequence[raw.types.DcOption],
    dc_id: int,
    *,
    prefer_media: bool = True,
    is_cdn: bool = False,
    ipv6: bool = False,
    prefer_obfuscated: bool = False,
) -> tuple[raw.types.DcOption, bool]:
    """Select the optimal ``DcOption`` for ``dc_id`` from ``help.GetConfig``.

    Returns ``(dc_option, is_media_dc)`` where ``is_media_dc`` is ``True`` only
    when an explicit ``dcOption.media_only`` endpoint was chosen.
    """
    candidates = [
        dc for dc in dc_options if dc.id == dc_id and bool(getattr(dc, "ipv6", False)) == ipv6
    ]
    if not candidates:
        raise ValueError(f"No DcOption entries found for DC{dc_id} (ipv6={ipv6}).")

    def _pick_preferred(opts: list[raw.types.DcOption]) -> raw.types.DcOption:
        if prefer_obfuscated:
            tcpo = [dc for dc in opts if getattr(dc, "tcpo_only", False)]
            if tcpo:
                return tcpo[0]
        # Prefer standard TCP options over tcpo_only when both are advertised.
        non_tcpo = [dc for dc in opts if not getattr(dc, "tcpo_only", False)]
        return non_tcpo[0] if non_tcpo else opts[0]

    if is_cdn:
        cdn_opts = [dc for dc in candidates if getattr(dc, "cdn", False)]
        if cdn_opts:
            return _pick_preferred(cdn_opts), False
        raise ValueError(f"No CDN DcOption found for DC{dc_id} (ipv6={ipv6}).")

    non_cdn = [dc for dc in candidates if not getattr(dc, "cdn", False)]
    if not non_cdn:
        raise ValueError(f"No non-CDN DcOption found for DC{dc_id} (ipv6={ipv6}).")

    if prefer_media:
        media_opts = [dc for dc in non_cdn if getattr(dc, "media_only", False)]
        if media_opts:
            return _pick_preferred(media_opts), True
        log.debug("No media_only DcOption advertised for DC%s; falling back to regular DC", dc_id)

    regular_opts = [dc for dc in non_cdn if not getattr(dc, "media_only", False)]
    if regular_opts:
        return _pick_preferred(regular_opts), False

    # Rare fallback if DC only advertises media_only entries.
    fallback = _pick_preferred(non_cdn)
    return fallback, bool(getattr(fallback, "media_only", False))


def build_cdn_iv(base_iv: bytes, offset: int) -> bytearray:
    """Compute the 16-byte AES-256-CTR IV for a Telegram CDN chunk at ``offset``.

    Per ``https://core.telegram.org/cdn#decrypting-files`` (and TDLib / tdesktop /
    Kurigram), the final 4 bytes of ``encryption_iv`` are replaced with the
    big-endian 32-bit unsigned integer ``offset // 16``.
    """
    if len(base_iv) != 16:
        raise ValueError(f"CDN encryption_iv must be 16 bytes, got {len(base_iv)}.")
    if offset < 0 or offset % 16 != 0:
        raise ValueError(f"CDN offset must be a non-negative multiple of 16, got {offset}.")
    counter = (offset // 16) & 0xFFFFFFFF
    return bytearray(base_iv[:12] + counter.to_bytes(4, "big"))


def decrypt_cdn_chunk(
    encrypted_bytes: bytes,
    encryption_key: bytes,
    encryption_iv: bytes,
    offset: int,
) -> bytes:
    """Decrypt a Telegram CDN chunk using ``kuricrypt`` hardware AES-256-CTR."""
    if not encrypted_bytes:
        return b""
    iv = build_cdn_iv(encryption_iv, offset)
    return kuricrypt.ctr256_decrypt(encrypted_bytes, encryption_key, iv, bytearray(1))


class ThroughputMeter:
    """Sliding-window throughput estimator tracking instant, average, and peak B/s."""

    def __init__(
        self,
        *,
        window_seconds: float = 1.5,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._window_seconds = window_seconds
        self._clock = clock
        self._start_time = clock()
        self._samples: deque[tuple[float, int]] = deque()
        self._window_bytes = 0
        self.downloaded_bytes = 0
        self.peak_bps = 0.0

    def record(self, num_bytes: int) -> tuple[float, float, float, float]:
        """Record ``num_bytes`` received and return ``(elapsed, instant_bps, avg_bps, peak_bps)``."""
        now = self._clock()
        self.downloaded_bytes += num_bytes
        if num_bytes > 0:
            self._samples.append((now, num_bytes))
            self._window_bytes += num_bytes

        cutoff = now - self._window_seconds
        while len(self._samples) > 1 and self._samples[0][0] < cutoff:
            _, dropped = self._samples.popleft()
            self._window_bytes -= dropped

        elapsed = max(now - self._start_time, 1e-6)
        avg_bps = self.downloaded_bytes / elapsed

        if not self._samples:
            instant_bps = 0.0
        elif len(self._samples) == 1:
            instant_bps = self._window_bytes / max(elapsed, 0.05)
        else:
            span = max(now - self._samples[0][0], min(elapsed, 0.05), 1e-3)
            instant_bps = self._window_bytes / span

        if self.downloaded_bytes > 0:
            self.peak_bps = max(self.peak_bps, instant_bps, avg_bps)

        return elapsed, instant_bps, avg_bps, self.peak_bps

    def summary(self) -> tuple[float, float, float]:
        """Return final ``(elapsed, average_bps, peak_bps)``."""
        elapsed = max(self._clock() - self._start_time, 1e-6)
        avg_bps = self.downloaded_bytes / elapsed
        peak_bps = max(self.peak_bps, avg_bps) if self.downloaded_bytes > 0 else 0.0
        return elapsed, avg_bps, peak_bps


def _pwrite_all(fd: int, data: bytes, offset: int) -> None:
    pwrite_all(fd, data, offset)


def _pread_exact(fd: int, offset: int, length: int) -> bytes:
    return pread_exact(fd, offset, length)


class PwriteFileWriter:
    """Zero-RAM out-of-order disk writer backed by ``os.open`` + ``os.pwrite``.

    Kept for direct compatibility; ``MediaPoolDownloader`` uses ``AsyncPwriteWriter``
    with a dedicated 2-worker executor and bounded 32 MiB write buffer.
    """

    def __init__(self, dest_path: Path, total_size: int = 0, *, overwrite: bool = True) -> None:
        self.dest_path = dest_path
        self.total_size = total_size
        self.overwrite = overwrite
        self.temp_path = part_path_for(dest_path)
        self._fd: int | None = None
        self._closed = False

    def open(self) -> None:
        self.dest_path.parent.mkdir(parents=True, exist_ok=True)
        if self.dest_path.exists() and not self.overwrite:
            raise FileExistsError(f"Destination file already exists: {self.dest_path}")

        flags = os.O_CREAT | os.O_RDWR | os.O_TRUNC | getattr(os, "O_BINARY", 0)
        fd = os.open(self.temp_path, flags, 0o644)
        try:
            if self.total_size > 0:
                os.ftruncate(fd, self.total_size)
        except Exception:
            os.close(fd)
            self._unlink_temp()
            raise
        self._fd = fd

    async def write_at(self, offset: int, data: bytes) -> None:
        if self._fd is None:
            raise RuntimeError("PwriteFileWriter is not open.")
        if not data:
            return
        await asyncio.to_thread(pwrite_all, self._fd, data, offset)

    async def read_at(self, offset: int, length: int) -> bytes:
        if self._fd is None:
            raise RuntimeError("PwriteFileWriter is not open.")
        return await asyncio.to_thread(pread_exact, self._fd, offset, length)

    async def finalize(self, actual_size: int | None = None) -> Path:
        if self._fd is None:
            raise RuntimeError("PwriteFileWriter is not open.")
        fd = self._fd
        self._fd = None
        self._closed = True

        def _finish() -> None:
            try:
                if actual_size is not None and actual_size != self.total_size:
                    os.ftruncate(fd, actual_size)
            finally:
                os.close(fd)
            os.replace(self.temp_path, self.dest_path)

        await asyncio.to_thread(_finish)
        return self.dest_path

    async def abort(self) -> None:
        fd = self._fd
        self._fd = None
        self._closed = True

        def _cleanup() -> None:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            self._unlink_temp()

        await asyncio.to_thread(_cleanup)

    def _unlink_temp(self) -> None:
        try:
            if self.temp_path.exists():
                self.temp_path.unlink()
        except OSError:
            pass


@dataclass
class _CdnState:
    """Shared state for an active Telegram CDN redirect."""

    dc_id: int
    file_token: bytes
    encryption_key: bytes
    encryption_iv: bytes
    pool: SessionPoolHandle
    healthy_pool: HealthySocketPool
    executor: HedgedChunkExecutor
    hashes: dict[int, raw.types.FileHash] = field(default_factory=dict)
    deferred_hashes: dict[int, raw.types.FileHash] = field(default_factory=dict)
    hash_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class KurigramSessionManager:
    """Manages shared DC auth keys and multi-connection ``media_only`` / CDN pools.

    For each foreign DC, runs ``auth.ExportAuthorization`` /
    ``auth.ImportAuthorization`` **once** and shares the resulting ``auth_key``
    across all parallel TCP ``DownloadSession`` sockets opened to that DC's
    ``media_only`` endpoint (each ``DownloadSession`` automatically generates a
    unique random 64-bit ``session_id``).
    """

    def __init__(self, client: Client) -> None:
        self._client = client
        self._config: raw.types.Config | None = None
        self._config_lock = asyncio.Lock()
        self._auth_locks: dict[tuple[int, bool], asyncio.Lock] = {}
        self._dc_auth_keys: dict[int, bytes] = {}
        self._cdn_auth_keys: dict[int, bytes] = {}
        self._origin_sessions: dict[int, Session] = {}
        self._active_sessions: set[Session] = set()
        self._warm_pools: dict[tuple[int, bool, bool], SessionPoolHandle] = {}
        self._pool_locks: dict[tuple[int, bool, bool], asyncio.Lock] = {}
        self._inflight_gates: dict[int, tuple[int, asyncio.Semaphore]] = {}

    def get_inflight_gate(self, dc_id: int, max_inflight: int) -> asyncio.Semaphore:
        """Return a shared per-DC in-flight RPC semaphore across concurrent batch downloads."""
        cap = max(1, int(max_inflight))
        entry = self._inflight_gates.get(dc_id)
        if entry is None or entry[0] != cap:
            sem = asyncio.Semaphore(cap)
            self._inflight_gates[dc_id] = (cap, sem)
            return sem
        return entry[1]

    def _pool_lock_for(self, key: tuple[int, bool, bool]) -> asyncio.Lock:
        lock = self._pool_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._pool_locks[key] = lock
        return lock

    async def get_config(self, *, refresh: bool = False) -> raw.types.Config:
        async with self._config_lock:
            if self._config is None or refresh:
                self._config = await self._client.invoke(raw.functions.help.GetConfig())
            return self._config

    def _lock_for(self, dc_id: int, is_cdn: bool) -> asyncio.Lock:
        key = (dc_id, is_cdn)
        lock = self._auth_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._auth_locks[key] = lock
        return lock

    async def _resolve_dc_option(
        self,
        dc_id: int,
        *,
        prefer_media: bool = True,
        is_cdn: bool = False,
    ) -> tuple[raw.types.DcOption, bool]:
        config = await self.get_config()
        try:
            return select_dc_option(
                config.dc_options,
                dc_id,
                prefer_media=prefer_media,
                is_cdn=is_cdn,
                ipv6=self._client.ipv6,
            )
        except ValueError:
            # Refresh help.GetConfig once in case Telegram advertised a new DC/CDN node.
            config = await self.get_config(refresh=True)
            return select_dc_option(
                config.dc_options,
                dc_id,
                prefer_media=prefer_media,
                is_cdn=is_cdn,
                ipv6=self._client.ipv6,
            )

    async def _ensure_dc_auth_key(self, dc_id: int) -> bytes:
        """Return an authorized ``auth_key`` for ``dc_id``, exporting auth at most once."""
        main_dc_id = await self._client.storage.dc_id()
        if dc_id == main_dc_id:
            return await self._client.storage.auth_key()

        if dc_id in self._dc_auth_keys:
            return self._dc_auth_keys[dc_id]

        async with self._lock_for(dc_id, False):
            if dc_id in self._dc_auth_keys:
                return self._dc_auth_keys[dc_id]

            dc_option, is_media = await self._resolve_dc_option(
                dc_id,
                prefer_media=False,
                is_cdn=False,
            )
            test_mode = await self._client.storage.test_mode()
            auth_key = await Auth(
                self._client,
                dc_id,
                dc_option.ip_address,
                dc_option.port,
                test_mode,
            ).create()

            origin = DownloadSession(
                self._client,
                dc_id,
                dc_option.ip_address,
                dc_option.port,
                auth_key,
                test_mode,
                is_media=is_media,
                is_cdn=False,
                auto_restart=True,
            )
            await origin.start()
            try:
                for attempt in range(3):
                    exported = await self._client.invoke(
                        raw.functions.auth.ExportAuthorization(dc_id=dc_id)
                    )
                    try:
                        await origin.invoke(
                            raw.functions.auth.ImportAuthorization(
                                id=exported.id,
                                bytes=exported.bytes,
                            )
                        )
                        break
                    except errors.AuthBytesInvalid:
                        if attempt == 2:
                            raise
                        continue
            except Exception:
                await origin.stop()
                raise

            self._dc_auth_keys[dc_id] = auth_key
            self._origin_sessions[dc_id] = origin
            self._active_sessions.add(origin)
            return auth_key

    async def _ensure_cdn_auth_key(self, dc_id: int, dc_option: raw.types.DcOption) -> bytes:
        """Create/cache an anonymous MTProto ``auth_key`` for an external CDN DC."""
        if dc_id in self._cdn_auth_keys:
            return self._cdn_auth_keys[dc_id]

        async with self._lock_for(dc_id, True):
            if dc_id in self._cdn_auth_keys:
                return self._cdn_auth_keys[dc_id]

            test_mode = await self._client.storage.test_mode()
            auth_key = await Auth(
                self._client,
                dc_id,
                dc_option.ip_address,
                dc_option.port,
                test_mode,
            ).create()
            self._cdn_auth_keys[dc_id] = auth_key
            return auth_key

    async def get_origin_session(self, dc_id: int) -> RpcSession:
        """Return an authorized non-CDN session on ``dc_id`` (for CDN hashes/reupload)."""
        main_dc_id = await self._client.storage.dc_id()
        if dc_id == main_dc_id:
            if self._client.session is None:
                raise ConnectionError("Kurigram main session is not connected.")
            return self._client.session

        if dc_id not in self._origin_sessions:
            await self._ensure_dc_auth_key(dc_id)
        return self._origin_sessions[dc_id]

    async def open_session(
        self,
        dc_id: int,
        *,
        prefer_media: bool = True,
        is_cdn: bool = False,
    ) -> RpcSession:
        """Open a single fresh ``DownloadSession`` reusing the cached DC ``auth_key``."""
        dc_option, is_media_dc = await self._resolve_dc_option(
            dc_id,
            prefer_media=prefer_media,
            is_cdn=is_cdn,
        )
        if is_cdn:
            auth_key = await self._ensure_cdn_auth_key(dc_id, dc_option)
        else:
            auth_key = await self._ensure_dc_auth_key(dc_id)

        test_mode = await self._client.storage.test_mode()
        sess = DownloadSession(
            self._client,
            dc_id,
            dc_option.ip_address,
            dc_option.port,
            auth_key,
            test_mode,
            is_media=is_media_dc,
            is_cdn=is_cdn,
            auto_restart=False,
        )
        try:
            await sess.start()
        except Exception:
            try:
                await sess.stop()
            except Exception:
                pass
            raise
        self._active_sessions.add(sess)
        return sess

    async def acquire_pool(
        self,
        dc_id: int,
        connections: int,
        *,
        prefer_media: bool = True,
        is_cdn: bool = False,
    ) -> SessionPoolHandle:
        """Return a warm pool of ``connections`` ``DownloadSession`` sockets sharing ``auth_key``.

        Reuses already-started sessions for the same ``(dc_id, prefer_media, is_cdn)``
        key across sequential or concurrent batch downloads so 4-8+ concurrent files
        share one bounded DC socket pool without per-file handshakes or socket storms.
        """
        pool_key = (dc_id, prefer_media, is_cdn)
        count = max(1, connections)

        async with self._pool_lock_for(pool_key):
            cached = self._warm_pools.get(pool_key)
            live_sessions: list[DownloadSession] = []
            if cached is not None:
                for sess in cached.sessions:
                    if (
                        isinstance(sess, DownloadSession)
                        and sess._state == SessionState.STARTED
                        and sess.is_started.is_set()
                    ):
                        live_sessions.append(sess)
                if len(live_sessions) >= count:
                    return SessionPoolHandle(
                        dc_id=cached.dc_id,
                        sessions=list(live_sessions[:count]),
                        is_media_dc=cached.is_media_dc,
                        is_cdn=cached.is_cdn,
                        server_address=cached.server_address,
                        port=cached.port,
                    )

            dc_option, is_media_dc = await self._resolve_dc_option(
                dc_id,
                prefer_media=prefer_media,
                is_cdn=is_cdn,
            )
            if is_cdn:
                auth_key = await self._ensure_cdn_auth_key(dc_id, dc_option)
            else:
                auth_key = await self._ensure_dc_auth_key(dc_id)

            test_mode = await self._client.storage.test_mode()
            needed = max(0, count - len(live_sessions))
            new_sessions: list[DownloadSession] = [
                DownloadSession(
                    self._client,
                    dc_id,
                    dc_option.ip_address,
                    dc_option.port,
                    auth_key,
                    test_mode,
                    is_media=is_media_dc,
                    is_cdn=is_cdn,
                    auto_restart=False,
                )
                for _ in range(needed)
            ]

            start_results = await asyncio.gather(
                *(s.start() for s in new_sessions),
                return_exceptions=True,
            )
            started: list[DownloadSession] = list(live_sessions)
            first_error: Exception | None = None
            for sess, res in zip(new_sessions, start_results, strict=True):
                if isinstance(res, Exception):
                    first_error = first_error or res
                    try:
                        await sess.stop()
                    except Exception:
                        pass
                else:
                    started.append(sess)
                    self._active_sessions.add(sess)

            if not started:
                raise first_error or ConnectionError(
                    f"Failed to start any MTProto session for DC{dc_id}"
                )

            handle = SessionPoolHandle(
                dc_id=dc_id,
                sessions=list(started),
                is_media_dc=is_media_dc,
                is_cdn=is_cdn,
                server_address=dc_option.ip_address,
                port=dc_option.port,
            )
            self._warm_pools[pool_key] = handle
            return SessionPoolHandle(
                dc_id=handle.dc_id,
                sessions=list(started[:count]),
                is_media_dc=handle.is_media_dc,
                is_cdn=handle.is_cdn,
                server_address=handle.server_address,
                port=handle.port,
            )

    async def release_pool(self, handle: SessionPoolHandle) -> None:
        """Keep healthy warm sessions alive for reuse; stop & prune dead/non-cached ones."""
        cached_sessions: set[int] = set()
        for warm in self._warm_pools.values():
            warm.sessions = [
                s
                for s in warm.sessions
                if isinstance(s, DownloadSession)
                and s._state == SessionState.STARTED
                and s.is_started.is_set()
            ]
            for sess in warm.sessions:
                cached_sessions.add(id(sess))

        # Prune any already-stopped replacement sessions so 4,000-file runs never leak memory.
        self._active_sessions = {
            s
            for s in self._active_sessions
            if not isinstance(s, DownloadSession) or s._state != SessionState.STOPPED
        }

        tasks = []
        for sess in handle.sessions:
            if id(sess) in cached_sessions:
                continue
            if isinstance(sess, Session):
                self._active_sessions.discard(sess)
            tasks.append(sess.stop())
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def close_all(self) -> None:
        """Stop every session tracked by this manager."""
        self._warm_pools.clear()
        sessions = list(self._active_sessions)
        self._active_sessions.clear()
        self._origin_sessions.clear()
        if sessions:
            await asyncio.gather(*(s.stop() for s in sessions), return_exceptions=True)


class MediaPoolDownloader:
    """High-speed multi-connection pipelined MTProto downloader.

    Coordinates ``HealthySocketPool`` (least-loaded healthy dispatch + background
    replacement), ``AdaptiveWindowController`` (burst-deduplicated AIMD +
    pool-wide flood pause gate), ``HedgedChunkExecutor`` (tail & straggler
    hedging), ``ResumeStateStore`` (crash-safe checkpoints), and
    ``AsyncPwriteWriter`` (dedicated 2-worker bounded disk writer).
    """

    def __init__(
        self,
        session_provider: SessionProvider,
        *,
        connections: int = 4,
        pipeline: int = 4,
        chunk_size: int = MAX_PART_SIZE,
        prefer_media_dc: bool = True,
        allow_cdn: bool = True,
        adaptive_window: bool = True,
        hedging: bool = True,
        resume: bool = False,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        aimd_config: AimdConfig | None = None,
        hedge_config: HedgeConfig | None = None,
        rpc_timeout: float = DEFAULT_RPC_TIMEOUT,
        max_flood_retries: int = DEFAULT_FLOOD_MAX_RETRIES,
        max_chunk_retries: int = DEFAULT_CHUNK_MAX_RETRIES,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        inflight_gate: asyncio.Semaphore | None = None,
    ) -> None:
        self._provider = session_provider
        self._connections = max(1, connections)
        self._pipeline = max(1, pipeline)
        self._chunk_size = chunk_size
        self._prefer_media_dc = prefer_media_dc
        self._allow_cdn = allow_cdn
        self._adaptive_window = adaptive_window
        self._hedging = hedging
        self._resume = resume
        self._max_buffered_bytes = max_buffered_bytes
        self._aimd_config = aimd_config
        self._hedge_config = hedge_config
        self._inflight_gate = inflight_gate
        self._rpc_timeout = rpc_timeout
        self._max_flood_retries = max_flood_retries
        self._max_chunk_retries = max_chunk_retries
        self._sleep = sleep_fn
        self._clock = clock

    def _make_session_opener(
        self,
        dc_id: int,
        *,
        prefer_media: bool,
        is_cdn: bool,
    ) -> Callable[[], Awaitable[RpcSession]] | None:
        open_fn = getattr(self._provider, "open_session", None)
        if not callable(open_fn):
            return None

        async def _open() -> RpcSession:
            return await open_fn(dc_id, prefer_media=prefer_media, is_cdn=is_cdn)

        return _open

    async def download(
        self,
        *,
        location: raw.base.InputFileLocation,
        dc_id: int,
        file_size: int,
        dest_path: Path,
        file_name: str,
        refresh_location: Callable[[], Awaitable[tuple[raw.base.InputFileLocation, int]]]
        | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        resume: bool | None = None,
    ) -> PoolDownloadMetrics:
        """Download the file into ``dest_path`` and return transfer metrics."""
        chunk_size = self._chunk_size
        known_size = file_size > 0
        total_parts = math.ceil(file_size / chunk_size) if known_size else 0
        effective_resume = (self._resume if resume is None else resume) and known_size

        # Crash-safe resume check BEFORE opening sockets or truncating .part.
        fingerprint = FileFingerprint.from_location(
            location,
            dc_id=dc_id,
            file_size=file_size,
            chunk_size=chunk_size,
        )
        resume_store = ResumeStateStore(
            dest_path,
            fingerprint,
            total_parts,
            enabled=effective_resume,
            clock=self._clock,
        )
        completed_ranges, resumed_bytes = resume_store.load_if_valid(part_path_for(dest_path))

        missing_parts: list[int] = completed_ranges.missing_parts(total_parts) if known_size else []
        remaining_chunks = len(missing_parts)

        if known_size:
            parts_to_fetch = max(1, remaining_chunks)
            eff_connections = min(self._connections, parts_to_fetch)
            eff_pipeline = min(self._pipeline, max(1, math.ceil(parts_to_fetch / eff_connections)))
        else:
            eff_connections = self._connections
            eff_pipeline = self._pipeline

        # Mutable shared download state
        current_location = location
        current_dc_id = dc_id
        ref_generation = 0
        flood_waits = 0
        retries = 0
        eof_offset: int | None = None
        max_written_end = resumed_bytes
        next_unknown_offset = 0
        next_unknown_part = 0
        status_note = ""

        archived_resets = 0
        archived_hedged_requests = 0
        archived_hedged_wins = 0

        migrate_lock = asyncio.Lock()
        refresh_lock = asyncio.Lock()
        cdn_lock = asyncio.Lock()
        cdn_state: _CdnState | None = None
        retired_pools: list[SessionPoolHandle] = []
        retired_healthy_pools: list[HealthySocketPool] = []
        flush_tasks: set[asyncio.Task[None]] = set()

        aimd_cfg = self._aimd_config or AimdConfig.for_pool(
            connections=eff_connections,
            pipeline=eff_pipeline,
            adaptive=self._adaptive_window,
            unknown_size=not known_size,
        )
        aimd = AdaptiveWindowController(aimd_cfg, clock=self._clock, sleep_fn=self._sleep)
        hedge_cfg = self._hedge_config or HedgeConfig(enabled=self._hedging)

        writer = AsyncPwriteWriter(
            dest_path,
            file_size if known_size else 0,
            overwrite=overwrite,
            max_buffered_bytes=self._max_buffered_bytes,
        )
        writer.open(resume_existing=(resumed_bytes > 0))
        meter = ThroughputMeter(clock=self._clock)

        # Fast-path when 100% of parts were already durable on disk from prior run.
        if known_size and remaining_chunks == 0:
            try:
                fin_t0 = self._clock()
                final_path = await writer.finalize(actual_size=file_size, fsync=True)
                await resume_store.cleanup()
                finalize_seconds = max(self._clock() - fin_t0, 0.0)
                if on_progress is not None:
                    on_progress(
                        ProgressEvent(
                            downloaded_bytes=file_size,
                            total_bytes=file_size,
                            elapsed_seconds=max(self._clock() - meter._start_time, 1e-6),
                            instant_bps=0.0,
                            average_bps=0.0,
                            peak_bps=0.0,
                            active_connections=0,
                            in_flight_requests=0,
                            dc_id=dc_id,
                            is_media_dc=self._prefer_media_dc,
                            is_cdn=False,
                            file_name=file_name,
                            healthy_connections=0,
                            window_limit=0,
                            retries=0,
                            resets=0,
                            hedged_requests=0,
                            resumed_bytes=resumed_bytes,
                            status_note="Resumed 100% from checkpoint",
                        )
                    )
                return PoolDownloadMetrics(
                    file_path=final_path,
                    file_name=final_path.name,
                    total_bytes=file_size,
                    elapsed_seconds=max(self._clock() - meter._start_time, 1e-6),
                    average_bps=0.0,
                    peak_bps=0.0,
                    dc_id=dc_id,
                    is_media_dc=self._prefer_media_dc,
                    is_cdn=False,
                    connections=0,
                    pipeline_depth=0,
                    chunk_size=chunk_size,
                    flood_waits=0,
                    retries=0,
                    resumed_bytes=resumed_bytes,
                    finalize_seconds=finalize_seconds,
                )
            except BaseException:
                if effective_resume:
                    await writer.suspend()
                    await resume_store.flush()
                else:
                    await writer.abort()
                    await resume_store.cleanup()
                raise

        try:
            pool = await self._provider.acquire_pool(
                current_dc_id,
                eff_connections,
                prefer_media=self._prefer_media_dc,
                is_cdn=False,
            )
        except BaseException:
            if effective_resume:
                await writer.suspend()
                await resume_store.flush()
            else:
                await writer.abort()
                await resume_store.cleanup()
            raise

        healthy_pool = HealthySocketPool(
            pool.sessions,
            opener=self._make_session_opener(
                current_dc_id,
                prefer_media=self._prefer_media_dc,
                is_cdn=False,
            ),
            clock=self._clock,
            sleep_fn=self._sleep,
        )
        hedged_executor = HedgedChunkExecutor(
            healthy_pool,
            aimd,
            hedge_cfg,
            clock=self._clock,
        )

        queue: asyncio.Queue[tuple[int, int, int] | None] = asyncio.Queue()
        if known_size:
            for part_idx in missing_parts:
                queue.put_nowait((part_idx, part_idx * chunk_size, chunk_size))

        def _active_handles() -> tuple[SessionPoolHandle, HealthySocketPool, HedgedChunkExecutor]:
            if cdn_state is not None:
                return cdn_state.pool, cdn_state.healthy_pool, cdn_state.executor
            return pool, healthy_pool, hedged_executor

        def _total_resets() -> int:
            total = archived_resets + healthy_pool.total_resets
            if cdn_state is not None:
                total += cdn_state.healthy_pool.total_resets
            return total

        def _total_hedged_requests() -> int:
            total = archived_hedged_requests + hedged_executor.hedged_requests
            if cdn_state is not None:
                total += cdn_state.executor.hedged_requests
            return total

        def _total_hedged_wins() -> int:
            total = archived_hedged_wins + hedged_executor.hedged_wins
            if cdn_state is not None:
                total += cdn_state.executor.hedged_wins
            return total

        def _emit_progress(
            *,
            elapsed: float | None = None,
            instant_bps: float | None = None,
            avg_bps: float | None = None,
            peak_bps: float | None = None,
        ) -> None:
            if on_progress is None:
                return
            if elapsed is None or instant_bps is None or avg_bps is None or peak_bps is None:
                elapsed, instant_bps, avg_bps, peak_bps = meter.record(0)
            active_pool, active_hp, _active_exec = _active_handles()
            on_progress(
                ProgressEvent(
                    downloaded_bytes=resumed_bytes + meter.downloaded_bytes,
                    total_bytes=file_size if known_size else (eof_offset or 0),
                    elapsed_seconds=elapsed,
                    instant_bps=instant_bps,
                    average_bps=avg_bps,
                    peak_bps=peak_bps,
                    active_connections=active_hp.total_count,
                    in_flight_requests=aimd.in_flight,
                    dc_id=active_pool.dc_id,
                    is_media_dc=active_pool.is_media_dc,
                    is_cdn=cdn_state is not None,
                    file_name=file_name,
                    healthy_connections=active_hp.healthy_count,
                    window_limit=aimd.target_window,
                    retries=retries,
                    resets=_total_resets(),
                    hedged_requests=_total_hedged_requests(),
                    resumed_bytes=resumed_bytes,
                    status_note=status_note,
                )
            )

        def _schedule_state_flush() -> None:
            if not resume_store.enabled:
                return
            task = asyncio.create_task(resume_store.flush())
            flush_tasks.add(task)
            task.add_done_callback(flush_tasks.discard)

        def _on_chunk_durable(part_idx: int, byte_len: int, head_sha256: str | None) -> None:
            if resume_store.mark_durable(part_idx, byte_len, head_sha256=head_sha256):
                _schedule_state_flush()

        async def _migrate_to_dc(target_dc: int) -> None:
            nonlocal pool, healthy_pool, hedged_executor, current_dc_id
            nonlocal archived_resets, archived_hedged_requests, archived_hedged_wins
            async with migrate_lock:
                if current_dc_id == target_dc and pool.dc_id == target_dc:
                    return
                log.info("Migrating download pool from DC%s to DC%s", current_dc_id, target_dc)
                new_pool = await self._provider.acquire_pool(
                    target_dc,
                    eff_connections,
                    prefer_media=self._prefer_media_dc,
                    is_cdn=False,
                )
                new_hp = HealthySocketPool(
                    new_pool.sessions,
                    opener=self._make_session_opener(
                        target_dc,
                        prefer_media=self._prefer_media_dc,
                        is_cdn=False,
                    ),
                    clock=self._clock,
                    sleep_fn=self._sleep,
                )
                new_exec = HedgedChunkExecutor(new_hp, aimd, hedge_cfg, clock=self._clock)

                archived_resets += healthy_pool.total_resets
                archived_hedged_requests += hedged_executor.hedged_requests
                archived_hedged_wins += hedged_executor.hedged_wins
                retired_pools.append(pool)
                retired_healthy_pools.append(healthy_pool)

                pool = new_pool
                healthy_pool = new_hp
                hedged_executor = new_exec
                current_dc_id = target_dc
                resume_store.update_dc_id(target_dc)

        async def _refresh_file_reference(seen_gen: int) -> None:
            nonlocal current_location, ref_generation
            if refresh_location is None:
                raise RuntimeError(
                    "FILE_REFERENCE_EXPIRED received but no refresh_location callback was provided."
                )
            async with refresh_lock:
                if ref_generation != seen_gen:
                    return
                new_loc, new_dc = await refresh_location()
                current_location = new_loc
                ref_generation += 1
                if new_dc and new_dc != current_dc_id:
                    await _migrate_to_dc(new_dc)

        async def _enter_cdn_mode(redirect: raw.types.upload.FileCdnRedirect) -> _CdnState:
            nonlocal cdn_state, archived_resets, archived_hedged_requests, archived_hedged_wins
            async with cdn_lock:
                if cdn_state is not None and cdn_state.file_token == redirect.file_token:
                    for fh in redirect.file_hashes:
                        cdn_state.hashes[fh.offset] = fh
                    return cdn_state

                cdn_pool = await self._provider.acquire_pool(
                    redirect.dc_id,
                    eff_connections,
                    prefer_media=False,
                    is_cdn=True,
                )
                cdn_hp = HealthySocketPool(
                    cdn_pool.sessions,
                    opener=self._make_session_opener(
                        redirect.dc_id,
                        prefer_media=False,
                        is_cdn=True,
                    ),
                    clock=self._clock,
                    sleep_fn=self._sleep,
                )
                cdn_exec = HedgedChunkExecutor(cdn_hp, aimd, hedge_cfg, clock=self._clock)

                if cdn_state is not None:
                    archived_resets += cdn_state.healthy_pool.total_resets
                    archived_hedged_requests += cdn_state.executor.hedged_requests
                    archived_hedged_wins += cdn_state.executor.hedged_wins
                    retired_pools.append(cdn_state.pool)
                    retired_healthy_pools.append(cdn_state.healthy_pool)

                state = _CdnState(
                    dc_id=redirect.dc_id,
                    file_token=redirect.file_token,
                    encryption_key=redirect.encryption_key,
                    encryption_iv=redirect.encryption_iv,
                    pool=cdn_pool,
                    healthy_pool=cdn_hp,
                    executor=cdn_exec,
                    hashes={fh.offset: fh for fh in redirect.file_hashes},
                )
                cdn_state = state
                return state

        async def _ensure_cdn_hashes(state: _CdnState, offset: int) -> None:
            if offset in state.hashes:
                return
            async with state.hash_lock:
                if offset in state.hashes:
                    return
                origin = await self._provider.get_origin_session(current_dc_id)
                fetched = await invoke_session_once(
                    origin,
                    raw.functions.upload.GetCdnFileHashes(
                        file_token=state.file_token,
                        offset=offset,
                    ),
                    timeout=self._rpc_timeout,
                )
                for fh in fetched:
                    state.hashes[fh.offset] = fh

        async def _verify_cdn_chunk(state: _CdnState, offset: int, decrypted: bytes) -> None:
            if not decrypted:
                return
            end = offset + len(decrypted)
            pos = offset
            while pos < end:
                if pos not in state.hashes:
                    await _ensure_cdn_hashes(state, pos)
                fh = state.hashes.get(pos)
                if fh is None:
                    covering = [
                        h for h in state.hashes.values() if h.offset <= pos < h.offset + h.limit
                    ]
                    if covering:
                        h = covering[0]
                        state.deferred_hashes[h.offset] = h
                        pos = min(end, h.offset + h.limit)
                        continue
                    raise CdnHashMismatchError(
                        f"Missing Telegram CDN FileHash entry for offset {pos}."
                    )

                block_end = fh.offset + fh.limit
                if block_end > end and (eof_offset is None or block_end < eof_offset):
                    if not known_size or block_end <= file_size:
                        state.deferred_hashes[fh.offset] = fh
                        pos = end
                        continue

                rel_start = pos - offset
                rel_end = min(len(decrypted), rel_start + fh.limit)
                part_slice = decrypted[rel_start:rel_end]
                digest = hashlib.sha256(part_slice).digest()
                if digest != fh.hash:
                    raise CdnHashMismatchError(
                        f"CDN SHA-256 mismatch at offset {pos} (len={len(part_slice)})."
                    )
                pos += len(part_slice)

        async def _fetch_cdn_chunk(
            state: _CdnState,
            offset: int,
            limit: int,
            *,
            is_tail: bool,
        ) -> bytes:
            nonlocal flood_waits, retries, status_note
            reupload_attempts = 0
            flood_attempts = 0
            cdn_attempts = 0
            tried_slots: set[int] = set()

            while True:
                last_slot_id: int | None = None

                async def _do_cdn_rpc(slot: SocketSlot) -> Any:
                    nonlocal last_slot_id
                    last_slot_id = slot.slot_id
                    return await invoke_session_once(
                        slot.session,
                        raw.functions.upload.GetCdnFile(
                            file_token=state.file_token,
                            offset=offset,
                            limit=limit,
                        ),
                        timeout=self._rpc_timeout,
                    )

                try:
                    resp, _hedge_won = await state.executor.fetch_chunk(
                        is_tail=is_tail,
                        fetch_on_slot=_do_cdn_rpc,
                        exclude=frozenset(tried_slots),
                        wait_timeout=self._rpc_timeout,
                    )
                except (errors.FloodWait, errors.FloodPremiumWait) as exc:
                    flood_waits += 1
                    retries += 1
                    flood_attempts += 1
                    if flood_attempts > self._max_flood_retries:
                        raise
                    wait_s = float(
                        getattr(exc, "value", None) or getattr(exc, "seconds", None) or 1
                    )
                    status_note = f"FloodWait {wait_s:.0f}s"
                    _emit_progress()
                    await aimd.pause_for_flood(wait_s)
                    status_note = ""
                    continue
                except (
                    OSError,
                    TimeoutError,
                    TransportError,
                    errors.InternalServerError,
                    errors.ServiceUnavailable,
                    errors.BadMsgNotification,
                ):
                    retries += 1
                    cdn_attempts += 1
                    if last_slot_id is not None:
                        tried_slots.add(last_slot_id)
                    if cdn_attempts > self._max_chunk_retries:
                        raise
                    if state.healthy_pool.healthy_count == 0:
                        status_note = "Reconnecting CDN sockets..."
                        _emit_progress()
                    if (
                        state.healthy_pool.total_count == 1
                        or cdn_attempts >= state.healthy_pool.total_count
                    ):
                        await self._sleep(min(0.2 * cdn_attempts, 1.5))
                    continue

                status_note = ""
                if isinstance(resp, raw.types.upload.CdnFileReuploadNeeded):
                    reupload_attempts += 1
                    retries += 1
                    if reupload_attempts > DEFAULT_CDN_REUPLOAD_RETRIES:
                        raise RuntimeError(
                            f"CDN reupload exceeded {DEFAULT_CDN_REUPLOAD_RETRIES} retries "
                            f"at offset {offset}."
                        )
                    origin = await self._provider.get_origin_session(current_dc_id)
                    reuploaded = await invoke_session_once(
                        origin,
                        raw.functions.upload.ReuploadCdnFile(
                            file_token=state.file_token,
                            request_token=resp.request_token,
                        ),
                        timeout=self._rpc_timeout,
                    )
                    if isinstance(reuploaded, list):
                        for fh in reuploaded:
                            state.hashes[fh.offset] = fh
                    continue

                if isinstance(resp, raw.types.upload.CdnFile):
                    encrypted = resp.bytes
                    if not encrypted:
                        return b""
                    decrypted = await asyncio.to_thread(
                        decrypt_cdn_chunk,
                        encrypted,
                        state.encryption_key,
                        state.encryption_iv,
                        offset,
                    )
                    await _verify_cdn_chunk(state, offset, decrypted)
                    return decrypted

                raise TypeError(f"Unexpected upload.GetCdnFile response: {type(resp).__name__}")

        async def _fetch_chunk(offset: int, limit: int, *, is_tail: bool) -> bytes:
            nonlocal flood_waits, retries, status_note
            flood_attempts = 0
            chunk_attempts = 0
            tried_slots: set[int] = set()

            while True:
                if cdn_state is not None:
                    return await _fetch_cdn_chunk(cdn_state, offset, limit, is_tail=is_tail)

                seen_gen = ref_generation
                active_hp = healthy_pool
                active_exec = hedged_executor
                last_slot_id: int | None = None

                async def _do_rpc(slot: SocketSlot) -> Any:
                    nonlocal last_slot_id
                    last_slot_id = slot.slot_id
                    return await invoke_session_once(
                        slot.session,
                        raw.functions.upload.GetFile(
                            location=current_location,
                            offset=offset,
                            limit=limit,
                            precise=False,
                            cdn_supported=self._allow_cdn,
                        ),
                        timeout=self._rpc_timeout,
                    )

                try:
                    resp, _hedge_won = await active_exec.fetch_chunk(
                        is_tail=is_tail,
                        fetch_on_slot=_do_rpc,
                        exclude=frozenset(tried_slots),
                        wait_timeout=self._rpc_timeout,
                    )
                except errors.FileMigrate as exc:
                    retries += 1
                    chunk_attempts += 1
                    if chunk_attempts > self._max_chunk_retries:
                        raise
                    tried_slots.clear()
                    await _migrate_to_dc(int(exc.value))
                    continue
                except errors.FileReferenceExpired:
                    retries += 1
                    chunk_attempts += 1
                    if chunk_attempts > self._max_chunk_retries:
                        raise
                    await _refresh_file_reference(seen_gen)
                    continue
                except (errors.FloodWait, errors.FloodPremiumWait) as exc:
                    flood_waits += 1
                    retries += 1
                    flood_attempts += 1
                    if flood_attempts > self._max_flood_retries:
                        raise
                    wait_s = float(
                        getattr(exc, "value", None) or getattr(exc, "seconds", None) or 1
                    )
                    status_note = f"FloodWait {wait_s:.0f}s"
                    _emit_progress()
                    await aimd.pause_for_flood(wait_s)
                    status_note = ""
                    continue
                except errors.OffsetInvalid:
                    if not known_size or (eof_offset is not None and offset >= eof_offset):
                        return b""
                    raise
                except (
                    OSError,
                    TimeoutError,
                    TransportError,
                    errors.InternalServerError,
                    errors.ServiceUnavailable,
                    errors.BadMsgNotification,
                ):
                    retries += 1
                    chunk_attempts += 1
                    if last_slot_id is not None:
                        tried_slots.add(last_slot_id)
                    if chunk_attempts > self._max_chunk_retries:
                        raise
                    if active_hp.healthy_count == 0:
                        status_note = "Reconnecting sockets..."
                        _emit_progress()
                    if active_hp.total_count == 1 or chunk_attempts >= active_hp.total_count:
                        await self._sleep(min(0.2 * chunk_attempts, 1.5))
                    continue

                status_note = ""
                if isinstance(resp, raw.types.upload.File):
                    return resp.bytes

                if isinstance(resp, raw.types.upload.FileCdnRedirect):
                    if not self._allow_cdn:
                        raise RuntimeError(
                            "Received FileCdnRedirect even though cdn_supported=False."
                        )
                    state = await _enter_cdn_mode(resp)
                    return await _fetch_cdn_chunk(state, offset, limit, is_tail=is_tail)

                raise TypeError(f"Unexpected upload.GetFile response: {type(resp).__name__}")

        def _next_unknown_job() -> tuple[int, int, int] | None:
            nonlocal next_unknown_offset, next_unknown_part
            if eof_offset is not None:
                return None
            job = (next_unknown_part, next_unknown_offset, chunk_size)
            next_unknown_part += 1
            next_unknown_offset += chunk_size
            return job

        async def _worker() -> None:
            nonlocal eof_offset, max_written_end, remaining_chunks
            while True:
                await aimd.acquire()
                try:
                    if known_size:
                        try:
                            job = queue.get_nowait()
                        except asyncio.QueueEmpty:
                            return
                        if job is None:
                            return
                    else:
                        job = _next_unknown_job()
                        if job is None:
                            return

                    part_idx, offset, limit = job
                    if eof_offset is not None and offset >= eof_offset:
                        continue

                    _, active_hp, _ = _active_handles()
                    is_tail = known_size and (queue.qsize() <= max(active_hp.total_count, 2))
                    if self._inflight_gate is not None:
                        async with self._inflight_gate:
                            data = await _fetch_chunk(offset, limit, is_tail=is_tail)
                    else:
                        data = await _fetch_chunk(offset, limit, is_tail=is_tail)
                finally:
                    aimd.release()

                if known_size:
                    remaining_chunks = max(0, remaining_chunks - 1)

                if not data:
                    if eof_offset is None or offset < eof_offset:
                        eof_offset = offset
                    continue

                await writer.enqueue_write(
                    part_idx,
                    offset,
                    data,
                    on_written=_on_chunk_durable if resume_store.enabled else None,
                )
                end_pos = offset + len(data)
                max_written_end = max(max_written_end, end_pos)
                if len(data) < limit:
                    if eof_offset is None or end_pos < eof_offset:
                        eof_offset = end_pos

                elapsed, instant_bps, avg_bps, peak_bps = meter.record(len(data))
                _emit_progress(
                    elapsed=elapsed,
                    instant_bps=instant_bps,
                    avg_bps=avg_bps,
                    peak_bps=peak_bps,
                )

        max_workers = max(1, eff_connections * eff_pipeline)
        worker_tasks: list[asyncio.Task[None]] = []
        try:
            for _ in range(max_workers):
                worker_tasks.append(asyncio.create_task(_worker()))

            await asyncio.gather(*worker_tasks)

            # Drain all queued async disk writes before deferred CDN verification or finalize.
            await writer.drain()

            actual_size = (
                eof_offset
                if eof_offset is not None
                else (file_size if known_size else max_written_end)
            )

            # Verify any deferred multi-chunk CDN hash blocks before finalizing.
            if cdn_state is not None and cdn_state.deferred_hashes:
                for fh in cdn_state.deferred_hashes.values():
                    if fh.offset >= actual_size:
                        continue
                    read_len = min(fh.limit, actual_size - fh.offset)
                    block = await writer.read_at(fh.offset, read_len)
                    if hashlib.sha256(block).digest() != fh.hash:
                        raise CdnHashMismatchError(
                            f"Deferred CDN SHA-256 mismatch at offset {fh.offset}."
                        )

            elapsed, avg_bps, peak_bps = meter.summary()

            if flush_tasks:
                await asyncio.gather(*list(flush_tasks), return_exceptions=True)

            fin_t0 = self._clock()
            final_path = await writer.finalize(actual_size=actual_size, fsync=True)
            await resume_store.cleanup()
            finalize_seconds = max(self._clock() - fin_t0, 0.0)

            status_note = ""
            _emit_progress(
                elapsed=elapsed,
                instant_bps=0.0,
                avg_bps=avg_bps,
                peak_bps=peak_bps,
            )

            active_pool, active_hp, _ = _active_handles()
            return PoolDownloadMetrics(
                file_path=final_path,
                file_name=final_path.name,
                total_bytes=actual_size,
                elapsed_seconds=elapsed,
                average_bps=avg_bps,
                peak_bps=peak_bps,
                dc_id=active_pool.dc_id,
                is_media_dc=active_pool.is_media_dc,
                is_cdn=cdn_state is not None,
                connections=active_hp.total_count,
                pipeline_depth=eff_pipeline,
                chunk_size=chunk_size,
                flood_waits=flood_waits,
                retries=retries,
                server_address=active_pool.server_address,
                resets=_total_resets(),
                hedged_requests=_total_hedged_requests(),
                hedged_wins=_total_hedged_wins(),
                resumed_bytes=resumed_bytes,
                finalize_seconds=finalize_seconds,
            )
        except BaseException as exc:
            for t in worker_tasks:
                if not t.done():
                    t.cancel()
            if worker_tasks:
                await asyncio.gather(*worker_tasks, return_exceptions=True)
            if flush_tasks:
                await asyncio.gather(*list(flush_tasks), return_exceptions=True)

            # Wipe partial + checkpoint on integrity error or when resume is disabled;
            # otherwise preserve both for instant crash-safe resume.
            if isinstance(exc, CdnHashMismatchError) or not effective_resume:
                await writer.abort()
                await resume_store.cleanup()
            else:
                await writer.suspend()
                await resume_store.flush()
            raise
        finally:
            hp_to_close = list(retired_healthy_pools)
            hp_to_close.append(healthy_pool)
            if cdn_state is not None:
                hp_to_close.append(cdn_state.healthy_pool)
            await asyncio.gather(
                *(hp.close() for hp in hp_to_close),
                return_exceptions=True,
            )

            pools_to_release = list(retired_pools)
            pools_to_release.append(pool)
            if cdn_state is not None:
                pools_to_release.append(cdn_state.pool)
            await asyncio.gather(
                *(self._provider.release_pool(p) for p in pools_to_release),
                return_exceptions=True,
            )


def _location_from_file_id(file_id_obj: FileId) -> raw.base.InputFileLocation:
    """Build the appropriate ``InputFileLocation`` from a decoded Kurigram ``FileId``."""
    file_type = file_id_obj.file_type
    if file_type == FileType.CHAT_PHOTO:
        chat_id = file_id_obj.chat_id
        if chat_id is None:
            raise ValueError("CHAT_PHOTO FileId is missing chat_id.")
        if chat_id > 0:
            peer: raw.base.InputPeer = raw.types.InputPeerUser(
                user_id=chat_id,
                access_hash=file_id_obj.chat_access_hash,
            )
        elif file_id_obj.chat_access_hash == 0:
            peer = raw.types.InputPeerChat(chat_id=-chat_id)
        else:
            peer = raw.types.InputPeerChannel(
                channel_id=pyrogram.utils.get_channel_id(chat_id),
                access_hash=file_id_obj.chat_access_hash,
            )
        return raw.types.InputPeerPhotoFileLocation(
            peer=peer,
            photo_id=file_id_obj.media_id,
            big=file_id_obj.thumbnail_source
            in (ThumbnailSource.CHAT_PHOTO_BIG, ThumbnailSource.CHAT_PHOTO_BIG_LEGACY),
        )

    if file_type == FileType.PHOTO:
        return raw.types.InputPhotoFileLocation(
            id=file_id_obj.media_id,
            access_hash=file_id_obj.access_hash,
            file_reference=file_id_obj.file_reference,
            thumb_size=file_id_obj.thumbnail_size,
        )

    return raw.types.InputDocumentFileLocation(
        id=file_id_obj.media_id,
        access_hash=file_id_obj.access_hash,
        file_reference=file_id_obj.file_reference,
        thumb_size=file_id_obj.thumbnail_size,
    )


def _extract_media_descriptor(message: Any) -> MediaDescriptor | None:
    """Extract downloadable media metadata & ``InputFileLocation`` from a Kurigram ``Message``."""
    available_media = (
        ("document", "document"),
        ("video", "video"),
        ("audio", "audio"),
        ("animation", "animation"),
        ("voice", "voice"),
        ("video_note", "video_note"),
        ("photo", "photo"),
        ("sticker", "sticker"),
    )

    media = None
    media_type = "document"
    for attr, label in available_media:
        candidate = getattr(message, attr, None)
        if candidate is not None:
            media = candidate
            media_type = label
            break

    if media is None or not getattr(media, "file_id", None):
        return None

    file_id_str = media.file_id
    decoded = FileId.decode(file_id_str)
    if decoded is None:
        return None

    location = _location_from_file_id(decoded)
    raw_name = ntpath.basename(getattr(media, "file_name", None) or "")
    if raw_name in ("", ".", ".."):
        mime_type = getattr(media, "mime_type", None) or ""
        ext = mimetypes.guess_extension(mime_type) or ""
        if not ext:
            if decoded.file_type in PHOTO_TYPES:
                ext = ".jpg"
            elif decoded.file_type in (FileType.VIDEO, FileType.ANIMATION, FileType.VIDEO_NOTE):
                ext = ".mp4"
            elif decoded.file_type == FileType.AUDIO:
                ext = ".mp3"
            elif decoded.file_type == FileType.VOICE:
                ext = ".ogg"
            elif decoded.file_type == FileType.STICKER:
                ext = ".webp"
            else:
                ext = ".bin"
        msg_id = getattr(message, "id", 0)
        raw_name = f"{media_type}_{msg_id}{ext}"

    return MediaDescriptor(
        location=location,
        dc_id=decoded.dc_id,
        file_size=int(getattr(media, "file_size", None) or 0),
        file_name=raw_name,
        mime_type=getattr(media, "mime_type", None) or "",
        media_type=media_type,
        file_id=file_id_str,
    )


class MtprotoBackend:
    """``DownloaderBackend`` implementation using Kurigram + ``MediaPoolDownloader``."""

    name: str = "mtproto"

    def __init__(
        self,
        settings: Settings,
        *,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ) -> None:
        self.settings = settings
        self._sleep = sleep_fn
        self._client: Client | None = None
        self._session_manager: KurigramSessionManager | None = None
        self._authorized: bool = False
        self._cached_is_premium: bool | None = None
        self._dialogs_warmed: bool = False
        self.destination_claims = DestinationClaims()

    def _build_client(self) -> Client:
        api_id, api_hash = self.settings.require_credentials()
        self.settings.mtproto_dir.mkdir(parents=True, exist_ok=True)
        protocol_factory = make_fast_protocol_factory(
            obfuscated=self.settings.mtproto_obfuscated,
            stream_limit=self.settings.mtproto_stream_limit,
            rcvbuf=self.settings.mtproto_rcvbuf,
        )
        return Client(
            name="tgdl_mtproto",
            api_id=api_id,
            api_hash=api_hash,
            workdir=self.settings.mtproto_dir,
            no_updates=True,
            skip_updates=True,
            takeout=False,
            sleep_threshold=0,
            protocol_factory=protocol_factory,
        )

    async def start(self) -> None:
        """Connect the Kurigram client without prompting for interactive auth."""
        if self._client is not None and self._client.is_connected:
            return
        # Silence noisy Kurigram TCP/session reconnect error spam during Rich progress.
        silence_pyrogram_transport_logs(logging.CRITICAL)
        self._client = self._build_client()
        self._authorized = await self._client.connect()
        self._session_manager = KurigramSessionManager(self._client)

    async def close(self) -> None:
        """Close all pooled download sessions and disconnect Kurigram."""
        if self._session_manager is not None:
            await self._session_manager.close_all()
            self._session_manager = None
        if self._client is not None:
            try:
                if self._client.is_connected:
                    await self._client.disconnect()
            finally:
                self._client = None
        self._authorized = False

    async def _ensure_connected(self) -> Client:
        if self._client is None or not self._client.is_connected:
            await self.start()
        assert self._client is not None
        return self._client

    async def authorize(
        self,
        *,
        use_qr: bool = False,
        prompt_phone: AuthPromptCallback | None = None,
        prompt_code: AuthPromptCallback | None = None,
        prompt_password: AuthPromptCallback | None = None,
        on_qr_link: QrCodeCallback | None = None,
    ) -> AccountStatus:
        """Authenticate the MTProto session via QR code or phone + code (+ 2FA)."""
        client = await self._ensure_connected()
        if self._authorized:
            status = await self.whoami()
            if status.authorized:
                return status

        ask_phone = prompt_phone or (lambda msg: input(f"{msg}: ").strip())
        ask_code = prompt_code or (lambda msg: input(f"{msg}: ").strip())
        ask_password = prompt_password or (lambda msg: input(f"{msg}: ").strip())

        if use_qr:
            # QRLogin.wait() relies on Dispatcher receiving UpdateLoginToken.
            prev_no_updates = getattr(client, "no_updates", True)
            client.no_updates = False
            try:
                qr_login = QRLogin(client)
                await qr_login.recreate()
                while True:
                    if on_qr_link is not None:
                        on_qr_link(qr_login.url)
                    else:
                        print(f"Scan Telegram QR login URL: {qr_login.url}")
                    try:
                        user = await qr_login.wait()
                        if user is not None:
                            break
                    except (TimeoutError, errors.AuthTokenExpired):
                        await qr_login.recreate()
                    except errors.SessionPasswordNeeded:
                        await self._complete_2fa(client, ask_password)
                        break
            finally:
                client.no_updates = prev_no_updates
        else:
            phone = (await asyncio.to_thread(ask_phone, "Phone number (e.g. +15551234567)")).strip()
            sent = await client.send_code(phone)
            code = (await asyncio.to_thread(ask_code, "Telegram login code")).strip()
            try:
                await client.sign_in(phone, sent.phone_code_hash, code)
            except errors.SessionPasswordNeeded:
                await self._complete_2fa(client, ask_password)

        self._authorized = True
        return await self.whoami()

    async def _complete_2fa(self, client: Client, ask_password: AuthPromptCallback) -> None:
        hint = await client.get_password_hint()
        prompt = f"2FA password (hint: {hint})" if hint else "2FA password"
        while True:
            password = await asyncio.to_thread(ask_password, prompt)
            try:
                await client.check_password(password)
                return
            except errors.PasswordHashInvalid:
                prompt = "Incorrect 2FA password, try again"

    async def whoami(self) -> AccountStatus:
        """Return current user account details and Premium status without prompting."""
        client = await self._ensure_connected()
        engine_version = f"kurigram {pyrogram.__version__} + kuricrypt"
        if not self._authorized:
            return AccountStatus(
                backend=self.name,
                authorized=False,
                engine_version=engine_version,
            )

        try:
            me = await client.get_me()
        except errors.Unauthorized:
            self._authorized = False
            return AccountStatus(
                backend=self.name,
                authorized=False,
                engine_version=engine_version,
            )

        full_name = " ".join(part for part in (me.first_name, me.last_name) if part) or None
        dc_id = await client.storage.dc_id()
        is_premium = bool(getattr(me, "is_premium", False))
        self._cached_is_premium = is_premium
        return AccountStatus(
            backend=self.name,
            authorized=True,
            user_id=me.id,
            username=me.username,
            full_name=full_name,
            is_premium=is_premium,
            dc_id=dc_id,
            engine_version=engine_version,
            extra={
                "connections": self.settings.mtproto_connections,
                "pipeline": self.settings.mtproto_pipeline,
                "chunk_size": self.settings.mtproto_chunk_size,
                "use_media_dc": self.settings.mtproto_use_media_dc,
                "allow_cdn": self.settings.mtproto_allow_cdn,
                "obfuscated": self.settings.mtproto_obfuscated,
                "adaptive_window": self.settings.mtproto_adaptive_window,
                "hedging": self.settings.mtproto_hedging,
                "resume": self.settings.mtproto_resume,
            },
        )

    async def list_saved_media(self, limit: int = 20) -> list[MediaItem]:
        """List recent downloadable media messages from Saved Messages (``'me'``)."""
        return await self.list_chat_media("me", limit=limit)

    async def list_chats(self, limit: int = 50) -> list[ChatSummary]:
        """List recent Telegram chats, channels, and groups (with Saved Messages first)."""
        client = await self._ensure_connected()
        if not self._authorized:
            raise RuntimeError(
                "MTProto session is not authorized. Run 'tgdl auth --backend mtproto' first."
            )

        me = await _call_with_flood_retry(lambda: client.get_me())
        me_id = int(getattr(me, "id", 0))
        chats: list[ChatSummary] = [
            ChatSummary(
                id=me_id,
                title="Saved Messages",
                chat_ref="me",
                username=getattr(me, "username", None),
                chat_type="saved",
                is_forum=False,
            )
        ]
        seen_ids: set[int] = {me_id}

        async for dialog in _iter_with_flood_retry(
            lambda: client.get_dialogs(limit=max(1, limit)),
            key_fn=lambda d: int(getattr(getattr(d, "chat", None), "id", 0)),
        ):
            chat = getattr(dialog, "chat", None)
            if chat is None:
                continue
            cid = int(getattr(chat, "id", 0))
            if cid == 0 or cid in seen_ids:
                continue
            seen_ids.add(cid)
            uname = getattr(chat, "username", None)
            title = (
                getattr(chat, "title", None)
                or " ".join(
                    p
                    for p in (
                        getattr(chat, "first_name", None),
                        getattr(chat, "last_name", None),
                    )
                    if p
                )
                or (f"@{uname}" if uname else str(cid))
            )
            raw_type = getattr(chat, "type", None)
            ctype = str(getattr(raw_type, "value", raw_type) or "chat").lower()
            is_forum = bool(getattr(chat, "is_forum", False))
            ref: str | int = f"@{uname}" if uname else cid
            chats.append(
                ChatSummary(
                    id=cid,
                    title=str(title).strip(),
                    chat_ref=ref,
                    username=str(uname) if uname else None,
                    chat_type=ctype,
                    is_forum=is_forum,
                )
            )
            if len(chats) >= limit + 1:
                break

        self._dialogs_warmed = True
        return chats

    @staticmethod
    def _normalize_chat_ref(chat_ref: str | int) -> tuple[str | int, str, int | None, str]:
        """Normalize a chat reference into ``(peer, link_prefix, url_topic_id, chat_label)``."""
        if isinstance(chat_ref, int):
            return chat_ref, str(chat_ref), None, str(chat_ref)

        raw_ref = chat_ref.strip().split("?", 1)[0].rstrip("/")
        low = raw_ref.lower()
        if low in ("me", "saved"):
            return "me", "me", None, "saved"
        if raw_ref.startswith(("https://t.me/c/", "http://t.me/c/", "t.me/c/")):
            parts = raw_ref.split("/c/", 1)[1].split("/")
            peer_id = int(f"-100{parts[0]}")
            url_topic_id = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
            return peer_id, str(peer_id), url_topic_id, str(peer_id)
        if raw_ref.startswith(("https://t.me/", "http://t.me/", "t.me/")):
            parts = raw_ref.split("t.me/", 1)[1].split("/")
            uname = parts[0].lstrip("@")
            url_topic_id = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
            return uname, f"@{uname}", url_topic_id, uname
        if raw_ref.lstrip("-").isdigit():
            peer_id = int(raw_ref)
            return peer_id, str(peer_id), None, str(peer_id)
        uname = raw_ref.lstrip("@")
        return uname, f"@{uname}", None, uname

    async def list_forum_topics(self, chat_ref: str | int) -> list[ForumTopicInfo]:
        """List all Forum Topics in a Telegram supergroup, sorted pinned-first then newest/ID."""
        client = await self._ensure_connected()
        if not self._authorized:
            raise RuntimeError(
                "MTProto session is not authorized. Run 'tgdl auth --backend mtproto' first."
            )

        peer, _, _, _ = self._normalize_chat_ref(chat_ref)
        await self._ensure_peer_resolved(client, peer)

        topics: list[ForumTopicInfo] = []
        async for t in _iter_with_flood_retry(
            lambda _cursor: client.get_forum_topics(peer),
            key_fn=lambda t: int(getattr(t, "id", 0)) or id(t),
            sleep_fn=self._sleep,
        ):
            tid = int(getattr(t, "id", 0))
            if tid <= 0 or bool(getattr(t, "is_deleted", False)):
                continue
            name = (
                str(getattr(t, "name", None) or getattr(t, "title", None) or "").strip()
                or f"Topic {tid}"
            )
            topics.append(
                ForumTopicInfo(
                    id=tid,
                    name=name,
                    unread_count=int(getattr(t, "unread_count", None) or 0),
                    is_closed=bool(getattr(t, "is_closed", False)),
                    is_pinned=bool(getattr(t, "is_pinned", False)),
                )
            )

        topics.sort(key=lambda t: (not t.is_pinned, -t.id))
        return topics

    async def _resolve_topic(
        self,
        client: Client,
        peer: str | int,
        topic: str | int,
    ) -> tuple[int, str | None]:
        """Resolve a forum topic name or numeric ID to ``(topic_id, topic_name_or_none)``."""
        if isinstance(topic, int):
            return topic, None
        cleaned = topic.strip()
        if cleaned.isdigit():
            return int(cleaned), None

        needle = cleaned.lower()
        exact_matches: list[tuple[int, str]] = []
        partial_matches: list[tuple[int, str]] = []
        all_topics: list[tuple[int, str]] = []

        async for t in _iter_with_flood_retry(
            lambda _cursor: client.get_forum_topics(peer),
            key_fn=lambda t: int(getattr(t, "id", 0)) or id(t),
            sleep_fn=self._sleep,
        ):
            tid = int(getattr(t, "id", 0))
            tname = str(getattr(t, "name", None) or getattr(t, "title", None) or "").strip()
            if tid <= 0:
                continue
            all_topics.append((tid, tname))
            low_name = tname.lower()
            if low_name == needle:
                exact_matches.append((tid, tname))
            elif needle in low_name:
                partial_matches.append((tid, tname))

        if len(exact_matches) == 1:
            return exact_matches[0]
        if len(exact_matches) > 1:
            choices = ", ".join(f"{name!r} (id={tid})" for tid, name in exact_matches)
            raise ValueError(
                f"Multiple topics named {topic!r} found: {choices}. Pass the numeric topic ID."
            )
        if len(partial_matches) == 1:
            return partial_matches[0]
        if len(partial_matches) > 1:
            choices = ", ".join(f"{name!r} (id={tid})" for tid, name in partial_matches)
            raise ValueError(
                f"Topic {topic!r} matched multiple topics: {choices}. Pass the exact name or numeric ID."
            )
        available = ", ".join(f"{name!r} (id={tid})" for tid, name in all_topics[:25])
        raise ValueError(
            f"Forum topic {topic!r} not found in {peer!r}. "
            f"Available topics: {available or '(none)'}"
        )

    async def _resolve_topic_id(
        self,
        client: Client,
        peer: str | int,
        topic: str | int,
    ) -> int:
        """Resolve a forum topic name or numeric ID to its Telegram topic/thread message ID."""
        tid, _ = await self._resolve_topic(client, peer, topic)
        return tid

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
        """Stream downloadable media messages from a chat/channel (or a specific forum topic)."""
        client = await self._ensure_connected()
        if not self._authorized:
            raise RuntimeError(
                "MTProto session is not authorized. Run 'tgdl auth --backend mtproto' first."
            )

        peer, prefix, url_topic_id, chat_label = self._normalize_chat_ref(chat_ref)
        normalized_types = {t.strip().lower() for t in media_types} if media_types else None
        has_active_filter = bool(media_filter and media_filter.is_active)
        await self._ensure_peer_resolved(client, peer)

        resolved_topic_id: int | None = None
        topic_label: str | None = None
        if topic is not None:
            resolved_topic_id, resolved_topic_name = await self._resolve_topic(client, peer, topic)
            topic_label = resolved_topic_name or f"topic_{resolved_topic_id}"
        elif url_topic_id is not None:
            resolved_topic_id = url_topic_id
            topic_label = f"topic_{resolved_topic_id}"

        items: list[MediaItem] = []
        page_buf: list[MediaItem] = []

        if resolved_topic_id is not None:

            def _make_gen(_cursor: Any) -> AsyncIterator[Any]:
                return client.get_discussion_replies(peer, resolved_topic_id)
        else:
            supports_offset_id = _accepts_kwarg(client.get_chat_history, "offset_id")

            def _make_gen(cursor: Any) -> AsyncIterator[Any]:
                kwargs: dict[str, Any] = {}
                if cursor is not None and supports_offset_id:
                    kwargs["offset_id"] = int(cursor)
                elif max_id is not None and max_id > 0 and supports_offset_id:
                    kwargs["offset_id"] = max_id + 1
                if (
                    cursor is None
                    and limit is not None
                    and min_id is None
                    and normalized_types is None
                    and not has_active_filter
                ):
                    kwargs["limit"] = max(limit * 4, 50)
                return client.get_chat_history(peer, **kwargs)

        try:
            async for msg in _iter_with_flood_retry(
                _make_gen,
                key_fn=lambda m: int(getattr(m, "id", 0)) or id(m),
                cursor_fn=lambda m: int(getattr(m, "id", 0)) or None,
                sleep_fn=self._sleep,
            ):
                msg_id = int(getattr(msg, "id", 0))
                if max_id is not None and msg_id > max_id:
                    continue
                if min_id is not None and msg_id < min_id:
                    break

                msg_ts = _extract_message_timestamp(msg)
                if (
                    media_filter is not None
                    and media_filter.after is not None
                    and msg_ts is not None
                    and msg_ts < media_filter.after
                ):
                    break

                desc = _extract_media_descriptor(msg)
                if desc is None:
                    continue
                if normalized_types and desc.media_type.lower() not in normalized_types:
                    continue

                chat_obj = getattr(msg, "chat", None)
                chat_id = chat_obj.id if chat_obj else 0
                effective_chat_label = chat_label
                if isinstance(peer, int) and chat_obj is not None:
                    preferred = getattr(chat_obj, "username", None) or getattr(
                        chat_obj, "title", None
                    )
                    if preferred:
                        effective_chat_label = str(preferred)

                caption = (getattr(msg, "caption", None) or "").strip()
                raw_group = getattr(msg, "media_group_id", None)
                media_group_id = str(raw_group) if raw_group not in (None, "", 0, "0") else None

                item = MediaItem(
                    chat_id=chat_id,
                    message_id=msg_id,
                    file_name=desc.file_name,
                    file_size=desc.file_size,
                    mime_type=desc.mime_type,
                    media_type=desc.media_type,
                    caption=caption,
                    link_hint=f"{prefix}:{msg_id}",
                    date=msg_ts,
                    source_label=_build_source_label(effective_chat_label, topic_label),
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
        finally:
            if on_page is not None and page_buf:
                batch = list(page_buf)
                page_buf.clear()
                on_page(batch)

        return items

    async def _ensure_peer_resolved(self, client: Client, chat_id: str | int) -> None:
        """Lazily warm Kurigram's peer cache via ``get_dialogs()`` only if a private ID is unknown."""
        if not isinstance(chat_id, int) or self._dialogs_warmed:
            return
        resolve_fn = getattr(client, "resolve_peer", None)
        get_dialogs_fn = getattr(client, "get_dialogs", None)
        if not callable(resolve_fn) or not callable(get_dialogs_fn):
            return
        try:
            await _call_with_flood_retry(lambda: resolve_fn(chat_id), sleep_fn=self._sleep)
        except (KeyError, ValueError, errors.PeerIdInvalid, errors.ChannelInvalid):
            self._dialogs_warmed = True
            async for _ in _iter_with_flood_retry(
                lambda _cursor: get_dialogs_fn(),
                key_fn=lambda d: getattr(getattr(d, "chat", None), "id", id(d)),
                sleep_fn=self._sleep,
            ):
                pass

    @staticmethod
    def _target_chat_id(target: DownloadTarget) -> str | int:
        if target.kind == "saved_messages":
            return "me"
        if target.kind == "public_link":
            return target.username or target.chat_ref or ""
        if target.kind == "private_link":
            if target.chat_ref is not None:
                return target.chat_ref
            if target.channel_id is not None:
                return int(f"-100{target.channel_id}")
            raise ValueError(f"Invalid private_link target: {target!r}")
        if target.chat_ref is None:
            raise ValueError(f"Invalid chat_message target: {target!r}")
        return target.chat_ref

    async def _resolve_message(self, target: DownloadTarget) -> Any:
        client = await self._ensure_connected()
        chat_id = self._target_chat_id(target)
        await self._ensure_peer_resolved(client, chat_id)
        msg = await _call_with_flood_retry(
            lambda: client.get_messages(chat_id=chat_id, message_ids=target.message_id),
            sleep_fn=self._sleep,
        )
        if msg is None or getattr(msg, "empty", False):
            raise ValueError(f"Message not found for target {target.raw!r}.")
        return msg

    async def expand_media_group(self, target: DownloadTarget) -> list[DownloadTarget]:
        """Expand an album/media-group target into all sibling message targets sorted by ID."""
        client = await self._ensure_connected()
        if not self._authorized:
            raise RuntimeError(
                "MTProto session is not authorized. Run 'tgdl auth --backend mtproto' first."
            )

        get_group_fn = getattr(client, "get_media_group", None)
        if not callable(get_group_fn):
            return [target]

        chat_id = self._target_chat_id(target)
        await self._ensure_peer_resolved(client, chat_id)

        try:
            group = await _call_with_flood_retry(
                lambda: get_group_fn(chat_id, target.message_id),
                sleep_fn=self._sleep,
            )
        except (ValueError, errors.MessageIdInvalid):
            return [target]

        if not group or len(group) <= 1:
            return [target]

        msg_ids = sorted(
            {
                int(getattr(m, "id", 0))
                for m in group
                if not getattr(m, "empty", False) and int(getattr(m, "id", 0)) > 0
            }
        )
        if len(msg_ids) <= 1:
            return [target]

        return [_target_for_sibling_message(target, mid) for mid in msg_ids]

    async def download(
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        no_cache: bool = False,
        resume: bool | None = None,
    ) -> DownloadResult:
        """Download media from ``target`` using the upgraded multi-connection pool."""
        await self._ensure_connected()
        if not self._authorized:
            raise RuntimeError(
                "MTProto session is not authorized. Run 'tgdl auth --backend mtproto' first."
            )
        assert self._session_manager is not None

        if self._cached_is_premium is None:
            status = await self.whoami()
            self._cached_is_premium = status.is_premium

        msg = await self._resolve_message(target)
        descriptor = _extract_media_descriptor(msg)
        if descriptor is None:
            raise ValueError(f"Message {target.raw!r} does not contain downloadable media.")

        safe_name = ntpath.basename(filename) if filename else descriptor.file_name
        if not safe_name or safe_name in (".", ".."):
            safe_name = descriptor.file_name
        dest_path = self.destination_claims.claim(
            Path(output_dir), safe_name, target, explicit_name=bool(filename)
        )
        safe_name = dest_path.name

        # no_cache=True (used by benchmarks) always disables resume for clean measurement.
        effective_resume = (
            False
            if no_cache
            else (self.settings.mtproto_resume if resume is None else bool(resume))
        )

        async def _refresh_location() -> tuple[raw.base.InputFileLocation, int]:
            refreshed_msg = await self._resolve_message(target)
            refreshed_desc = _extract_media_descriptor(refreshed_msg)
            if refreshed_desc is None:
                raise ValueError(
                    f"Refreshed message {target.raw!r} no longer contains downloadable media."
                )
            return refreshed_desc.location, refreshed_desc.dc_id

        total_dc_inflight = max(
            1, self.settings.mtproto_connections * self.settings.mtproto_pipeline
        )
        gate_fn = getattr(self._session_manager, "get_inflight_gate", None)
        dc_gate = gate_fn(descriptor.dc_id, total_dc_inflight) if callable(gate_fn) else None

        downloader = MediaPoolDownloader(
            self._session_manager,
            connections=self.settings.mtproto_connections,
            pipeline=self.settings.mtproto_pipeline,
            chunk_size=self.settings.mtproto_chunk_size,
            prefer_media_dc=self.settings.mtproto_use_media_dc,
            allow_cdn=self.settings.mtproto_allow_cdn,
            adaptive_window=self.settings.mtproto_adaptive_window,
            hedging=self.settings.mtproto_hedging,
            resume=effective_resume,
            inflight_gate=dc_gate,
        )

        metrics = await downloader.download(
            location=descriptor.location,
            dc_id=descriptor.dc_id,
            file_size=descriptor.file_size,
            dest_path=dest_path,
            file_name=safe_name,
            refresh_location=_refresh_location,
            on_progress=on_progress,
            overwrite=overwrite,
            resume=effective_resume,
        )

        return DownloadResult(
            backend=self.name,
            file_path=metrics.file_path,
            file_name=metrics.file_name,
            total_bytes=metrics.total_bytes,
            elapsed_seconds=metrics.elapsed_seconds,
            average_bps=metrics.average_bps,
            peak_bps=metrics.peak_bps,
            is_premium=bool(self._cached_is_premium),
            dc_id=metrics.dc_id,
            is_media_dc=metrics.is_media_dc,
            is_cdn=metrics.is_cdn,
            connections=metrics.connections,
            pipeline_depth=metrics.pipeline_depth,
            chunk_size=metrics.chunk_size,
            flood_waits=metrics.flood_waits,
            retries=metrics.retries,
            resets=metrics.resets,
            hedged_requests=metrics.hedged_requests,
            hedged_wins=metrics.hedged_wins,
            resumed_bytes=metrics.resumed_bytes,
            finalize_seconds=metrics.finalize_seconds,
            extra={
                "server_address": metrics.server_address,
                "media_type": descriptor.media_type,
                "mime_type": descriptor.mime_type,
                "obfuscated": self.settings.mtproto_obfuscated,
            },
        )
