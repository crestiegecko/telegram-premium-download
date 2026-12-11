"""Comprehensive tests for the custom multi-connection pipelined MTProto backend."""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
from pathlib import Path
from typing import Any

import kuricrypt
import pytest
from pyrogram import errors, raw

from telegram_premium_download.backends.mtproto_backend import (
    CdnHashMismatchError,
    MediaPoolDownloader,
    MtprotoBackend,
    SessionPoolHandle,
    build_cdn_iv,
    decrypt_cdn_chunk,
    select_dc_option,
)
from telegram_premium_download.config import Settings
from telegram_premium_download.models import ProgressEvent
from telegram_premium_download.protocol import DownloaderBackend

# ---------------------------------------------------------------------------
# Helpers / Fakes
# ---------------------------------------------------------------------------


def _make_location(file_ref: bytes = b"ref-v1") -> raw.types.InputDocumentFileLocation:
    return raw.types.InputDocumentFileLocation(
        id=123456789,
        access_hash=987654321,
        file_reference=file_ref,
        thumb_size="",
    )


class FakeSession:
    """In-memory fake MTProto session invoking an async handler per RPC."""

    def __init__(self, handler: Any, *, dc_id: int, index: int = 0) -> None:
        self._handler = handler
        self.dc_id = dc_id
        self.index = index
        self.stopped = False
        self.in_flight = 0
        self.max_in_flight = 0
        self.calls: list[Any] = []

    async def invoke(
        self,
        query: Any,
        retries: int = 10,
        timeout: float = 30.0,
        sleep_threshold: float = 0.0,
        retry_delay: float = 1.0,
    ) -> Any:
        _ = (retries, timeout, sleep_threshold, retry_delay)
        self.calls.append(query)
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            return await self._handler(self, query)
        finally:
            self.in_flight -= 1

    async def stop(self) -> None:
        self.stopped = True


class FakeSessionProvider:
    """Fake ``SessionProvider`` building ``FakeSession`` pools per DC."""

    def __init__(
        self,
        handlers_by_dc: dict[int, Any],
        *,
        media_dcs: set[int] | None = None,
        origin_handlers: dict[int, Any] | None = None,
    ) -> None:
        self.handlers_by_dc = handlers_by_dc
        self.media_dcs = media_dcs if media_dcs is not None else set(handlers_by_dc.keys())
        self.origin_handlers = origin_handlers or handlers_by_dc
        self.acquired: list[SessionPoolHandle] = []
        self.released: list[SessionPoolHandle] = []
        self.origin_sessions: dict[int, FakeSession] = {}

    async def acquire_pool(
        self,
        dc_id: int,
        connections: int,
        *,
        prefer_media: bool = True,
        is_cdn: bool = False,
    ) -> SessionPoolHandle:
        handler = self.handlers_by_dc[dc_id]
        sessions = [FakeSession(handler, dc_id=dc_id, index=i) for i in range(connections)]
        is_media = (not is_cdn) and prefer_media and (dc_id in self.media_dcs)
        handle = SessionPoolHandle(
            dc_id=dc_id,
            sessions=sessions,
            is_media_dc=is_media,
            is_cdn=is_cdn,
            server_address=f"149.154.167.{dc_id}",
            port=443,
        )
        self.acquired.append(handle)
        return handle

    async def get_origin_session(self, dc_id: int) -> FakeSession:
        if dc_id not in self.origin_sessions:
            self.origin_sessions[dc_id] = FakeSession(
                self.origin_handlers[dc_id],
                dc_id=dc_id,
                index=-1,
            )
        return self.origin_sessions[dc_id]

    async def release_pool(self, handle: SessionPoolHandle) -> None:
        for sess in handle.sessions:
            await sess.stop()
        self.released.append(handle)


# ---------------------------------------------------------------------------
# 1. Protocol conformance & real kuricrypt ARMv8-CE / AES-NI microbenchmark
# ---------------------------------------------------------------------------


def test_mtproto_backend_satisfies_protocol() -> None:
    backend = MtprotoBackend(Settings())
    assert backend.name == "mtproto"
    assert isinstance(backend, DownloaderBackend)


def test_kuricrypt_throughput_microbenchmark() -> None:
    """Verify real hardware-accelerated kuricrypt AES-256-IGE & CTR exceed 100 MB/s."""
    size_bytes = 16 * 1024 * 1024  # 16 MiB
    payload = os.urandom(size_bytes)
    key = os.urandom(32)
    ige_iv = os.urandom(32)
    ctr_iv = os.urandom(12) + b"\x00\x00\x00\x00"

    t0 = time.perf_counter()
    ct_ige = kuricrypt.ige256_encrypt(payload, key, ige_iv)
    pt_ige = kuricrypt.ige256_decrypt(ct_ige, key, ige_iv)
    elapsed_ige = time.perf_counter() - t0
    assert pt_ige == payload
    # 16 MiB encrypt + 16 MiB decrypt = 32 MiB processed
    ige_mbs = (2 * size_bytes) / elapsed_ige / 1_000_000
    assert ige_mbs > 100.0, f"kuricrypt AES-256-IGE too slow: {ige_mbs:.1f} MB/s"

    t1 = time.perf_counter()
    ct_ctr = kuricrypt.ctr256_encrypt(payload, key, bytearray(ctr_iv), bytearray(1))
    pt_ctr = kuricrypt.ctr256_decrypt(ct_ctr, key, bytearray(ctr_iv), bytearray(1))
    elapsed_ctr = time.perf_counter() - t1
    assert pt_ctr == payload
    ctr_mbs = (2 * size_bytes) / elapsed_ctr / 1_000_000
    assert ctr_mbs > 100.0, f"kuricrypt AES-256-CTR too slow: {ctr_mbs:.1f} MB/s"


# ---------------------------------------------------------------------------
# 2. media_only DC option selection
# ---------------------------------------------------------------------------


def test_select_dc_option_prefers_media_only_and_falls_back() -> None:
    dc_options = [
        raw.types.DcOption(id=2, ip_address="149.154.167.50", port=443, media_only=False),
        raw.types.DcOption(
            id=2, ip_address="149.154.167.222", port=443, media_only=True, tcpo_only=True
        ),
        raw.types.DcOption(id=2, ip_address="149.154.167.151", port=443, media_only=True),
        raw.types.DcOption(id=2, ip_address="2001:67c:4e8:f002::a", port=443, ipv6=True),
        raw.types.DcOption(id=5, ip_address="91.108.56.130", port=443, media_only=False),
        raw.types.DcOption(id=203, ip_address="149.154.175.203", port=443, cdn=True),
    ]

    # Prefer media_only on DC2 -> selects non-tcpo_only media IP and reports is_media_dc=True.
    opt, is_media = select_dc_option(dc_options, 2, prefer_media=True)
    assert opt.ip_address == "149.154.167.151"
    assert is_media is True

    # Disable media_only -> selects regular IP and reports is_media_dc=False.
    opt_reg, is_media_reg = select_dc_option(dc_options, 2, prefer_media=False)
    assert opt_reg.ip_address == "149.154.167.50"
    assert is_media_reg is False

    # DC5 has no media_only entry -> falls back cleanly to regular DC5.
    opt_dc5, is_media_dc5 = select_dc_option(dc_options, 5, prefer_media=True)
    assert opt_dc5.ip_address == "91.108.56.130"
    assert is_media_dc5 is False

    # CDN DC203 -> selects CDN entry.
    opt_cdn, is_media_cdn = select_dc_option(dc_options, 203, is_cdn=True)
    assert opt_cdn.ip_address == "149.154.175.203"
    assert is_media_cdn is False

    # IPv6 option filtering.
    opt_v6, is_media_v6 = select_dc_option(dc_options, 2, prefer_media=True, ipv6=True)
    assert opt_v6.ip_address == "2001:67c:4e8:f002::a"
    assert is_media_v6 is False

    with pytest.raises(ValueError, match="DC99"):
        select_dc_option(dc_options, 99)


# ---------------------------------------------------------------------------
# 3. Multi-connection pipelined out-of-order os.pwrite assembly
# ---------------------------------------------------------------------------


async def test_out_of_order_pwrite_assembly_matches_sha256(tmp_path: Path) -> None:
    chunk_size = 64 * 1024  # 64 KiB
    # 24 full chunks + non-multiple tail (17,321 bytes)
    payload = os.urandom(24 * chunk_size + 17_321)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    seen_queries: list[raw.functions.upload.GetFile] = []

    async def handler(_sess: FakeSession, query: Any) -> raw.types.upload.File:
        assert isinstance(query, raw.functions.upload.GetFile)
        assert query.precise is False
        seen_queries.append(query)
        # Reverse delay so later chunks arrive BEFORE earlier chunks (forces out-of-order pwrite).
        part_idx = query.offset // chunk_size
        delay = max(0.0, (25 - part_idx) * 0.001)
        await asyncio.sleep(delay)
        data = payload[query.offset : query.offset + query.limit]
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=data,
        )

    provider = FakeSessionProvider({2: handler}, media_dcs={2})
    downloader = MediaPoolDownloader(
        provider,
        connections=4,
        pipeline=4,
        chunk_size=chunk_size,
        prefer_media_dc=True,
        allow_cdn=True,
    )

    progress_events: list[ProgressEvent] = []
    dest = tmp_path / "random_video.mp4"
    metrics = await downloader.download(
        location=_make_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
        on_progress=progress_events.append,
    )

    assert dest.exists()
    assert not dest.with_name(f".{dest.name}.tgdl.part").exists()
    assembled = dest.read_bytes()
    assert len(assembled) == len(payload)
    assert hashlib.sha256(assembled).hexdigest() == expected_sha256

    assert metrics.dc_id == 2
    assert metrics.is_media_dc is True
    assert metrics.is_cdn is False
    assert metrics.connections == 4
    assert metrics.pipeline_depth == 4
    assert metrics.total_bytes == len(payload)
    assert metrics.flood_waits == 0
    assert len(seen_queries) == 25
    assert len(progress_events) >= 25
    assert all(ev.is_media_dc is True and ev.dc_id == 2 for ev in progress_events)
    assert progress_events[-1].downloaded_bytes == len(payload)
    assert len(provider.released) == 1
    assert all(s.stopped for s in provider.released[0].sessions)


async def test_unknown_file_size_streaming_handles_eof_and_offset_invalid(tmp_path: Path) -> None:
    chunk_size = 64 * 1024
    payload = os.urandom(5 * chunk_size + 4321)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    async def handler(_sess: FakeSession, query: Any) -> raw.types.upload.File:
        assert isinstance(query, raw.functions.upload.GetFile)
        await asyncio.sleep(0.002)
        if query.offset > len(payload):
            raise errors.OffsetInvalid()
        data = payload[query.offset : query.offset + query.limit]
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=data,
        )

    provider = FakeSessionProvider({2: handler})
    downloader = MediaPoolDownloader(
        provider,
        connections=3,
        pipeline=2,
        chunk_size=chunk_size,
    )
    dest = tmp_path / "unknown_size.bin"
    metrics = await downloader.download(
        location=_make_location(),
        dc_id=2,
        file_size=0,  # Unknown file size!
        dest_path=dest,
        file_name=dest.name,
    )

    assert dest.read_bytes() == payload
    assert hashlib.sha256(dest.read_bytes()).hexdigest() == expected_sha256
    assert metrics.total_bytes == len(payload)


# ---------------------------------------------------------------------------
# 4. True in-flight pipelining concurrency (N * K simultaneous RPCs)
# ---------------------------------------------------------------------------


async def test_true_in_flight_pipelining_concurrency(tmp_path: Path) -> None:
    n_conn = 4
    k_pipe = 4
    expected_peak = n_conn * k_pipe
    chunk_size = 64 * 1024
    payload = os.urandom(32 * chunk_size)

    current_in_flight = 0
    max_in_flight = 0
    all_slots_filled = asyncio.Event()

    async def handler(_sess: FakeSession, query: Any) -> raw.types.upload.File:
        nonlocal current_in_flight, max_in_flight
        current_in_flight += 1
        max_in_flight = max(max_in_flight, current_in_flight)
        if current_in_flight >= expected_peak:
            all_slots_filled.set()
        try:
            # Wait briefly for all N*K coroutines to reach the RPC concurrently.
            try:
                await asyncio.wait_for(all_slots_filled.wait(), timeout=1.0)
            except TimeoutError:
                pass
            return raw.types.upload.File(
                type=raw.types.storage.FileUnknown(),
                mtime=0,
                bytes=payload[query.offset : query.offset + query.limit],
            )
        finally:
            current_in_flight -= 1

    provider = FakeSessionProvider({2: handler})
    downloader = MediaPoolDownloader(
        provider,
        connections=n_conn,
        pipeline=k_pipe,
        chunk_size=chunk_size,
        adaptive_window=False,
    )
    dest = tmp_path / "pipeline_test.bin"
    await downloader.download(
        location=_make_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
    )

    assert max_in_flight == expected_peak
    pool = provider.acquired[0]
    assert len(pool.sessions) == n_conn
    # Every TCP connection pipelined K concurrent requests simultaneously.
    assert all(sess.max_in_flight == k_pipe for sess in pool.sessions)
    assert dest.read_bytes() == payload


# ---------------------------------------------------------------------------
# 5. FileMigrate DC switch test
# ---------------------------------------------------------------------------


async def test_file_migrate_switches_pool_and_completes(tmp_path: Path) -> None:
    chunk_size = 64 * 1024
    payload = os.urandom(8 * chunk_size + 512)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    async def dc2_handler(_sess: FakeSession, _query: Any) -> Any:
        await asyncio.sleep(0.002)
        raise errors.FileMigrate(value=4)

    async def dc4_handler(_sess: FakeSession, query: Any) -> raw.types.upload.File:
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    provider = FakeSessionProvider({2: dc2_handler, 4: dc4_handler}, media_dcs={2, 4})
    downloader = MediaPoolDownloader(
        provider,
        connections=2,
        pipeline=2,
        chunk_size=chunk_size,
    )

    dest = tmp_path / "migrated.bin"
    metrics = await downloader.download(
        location=_make_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
    )

    assert hashlib.sha256(dest.read_bytes()).hexdigest() == expected_sha256
    assert metrics.dc_id == 4
    assert metrics.is_media_dc is True
    assert metrics.retries >= 1
    # DC2 pool acquired initially, DC4 pool acquired ONCE via _migrate_lock, both released.
    assert [p.dc_id for p in provider.acquired] == [2, 4]
    assert {p.dc_id for p in provider.released} == {2, 4}


# ---------------------------------------------------------------------------
# 6. FileReferenceExpired single-refresh lock test
# ---------------------------------------------------------------------------


async def test_file_reference_expired_refreshes_once_under_lock(tmp_path: Path) -> None:
    chunk_size = 64 * 1024
    payload = os.urandom(12 * chunk_size)
    refresh_calls = 0

    async def handler(_sess: FakeSession, query: Any) -> raw.types.upload.File:
        assert isinstance(query, raw.functions.upload.GetFile)
        if query.location.file_reference == b"stale-ref":
            await asyncio.sleep(0.005)
            raise errors.FileReferenceExpired()
        assert query.location.file_reference == b"fresh-ref"
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    async def refresh_location() -> tuple[raw.base.InputFileLocation, int]:
        nonlocal refresh_calls
        refresh_calls += 1
        # Sleep inside lock so all other failing workers queue behind the single refresh.
        await asyncio.sleep(0.02)
        return _make_location(b"fresh-ref"), 2

    provider = FakeSessionProvider({2: handler})
    downloader = MediaPoolDownloader(
        provider,
        connections=4,
        pipeline=3,
        chunk_size=chunk_size,
    )

    dest = tmp_path / "refreshed.bin"
    metrics = await downloader.download(
        location=_make_location(b"stale-ref"),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
        refresh_location=refresh_location,
    )

    assert refresh_calls == 1
    assert dest.read_bytes() == payload
    assert metrics.retries >= 1


# ---------------------------------------------------------------------------
# 7. FloodWait & FloodPremiumWait retry and counter test
# ---------------------------------------------------------------------------


async def test_flood_wait_and_flood_premium_wait_retry_and_count(tmp_path: Path) -> None:
    chunk_size = 64 * 1024
    payload = os.urandom(6 * chunk_size)
    recorded_sleeps: list[float] = []
    injected_errors = [
        errors.FloodWait(value=2),
        errors.FloodPremiumWait(value=3),
    ]

    async def fake_sleep(seconds: float) -> None:
        recorded_sleeps.append(seconds)

    async def handler(_sess: FakeSession, query: Any) -> raw.types.upload.File:
        if query.offset == 0 and injected_errors:
            raise injected_errors.pop(0)
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    provider = FakeSessionProvider({2: handler})
    downloader = MediaPoolDownloader(
        provider,
        connections=2,
        pipeline=2,
        chunk_size=chunk_size,
        sleep_fn=fake_sleep,
    )

    dest = tmp_path / "flood_retry.bin"
    metrics = await downloader.download(
        location=_make_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
    )

    assert dest.read_bytes() == payload
    assert metrics.flood_waits == 2
    assert metrics.retries >= 2
    assert recorded_sleeps == [2.0, 3.0]


# ---------------------------------------------------------------------------
# 8. CDN FileCdnRedirect AES-256-CTR decrypt + SHA-256 hash verification
# ---------------------------------------------------------------------------


def _build_cdn_hashes(
    plaintext: bytes, hash_block_size: int = 128 * 1024
) -> list[raw.types.FileHash]:
    hashes: list[raw.types.FileHash] = []
    for off in range(0, len(plaintext), hash_block_size):
        block = plaintext[off : off + hash_block_size]
        hashes.append(
            raw.types.FileHash(
                offset=off,
                limit=len(block),
                hash=hashlib.sha256(block).digest(),
            )
        )
    return hashes


def test_build_cdn_iv_and_decrypt_helper() -> None:
    key = os.urandom(32)
    base_iv = os.urandom(12) + b"\x00\x00\x00\x00"
    plaintext = os.urandom(256 * 1024 + 999)
    ciphertext = kuricrypt.ctr256_encrypt(plaintext, key, bytearray(base_iv), bytearray(1))

    offset = 128 * 1024
    iv = build_cdn_iv(base_iv, offset)
    assert iv[:12] == base_iv[:12]
    assert int.from_bytes(iv[12:], "big") == offset // 16

    dec = decrypt_cdn_chunk(ciphertext[offset:], key, base_iv, offset)
    assert dec == plaintext[offset:]


async def test_cdn_redirect_decrypt_reupload_and_sha256_verify(tmp_path: Path) -> None:
    chunk_size = 256 * 1024  # 256 KiB (2 × 128 KiB hash blocks per chunk)
    hash_block_size = 128 * 1024
    payload = os.urandom(4 * chunk_size + 7777)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    key = os.urandom(32)
    base_iv = os.urandom(12) + b"\x00\x00\x00\x00"
    encrypted_payload = kuricrypt.ctr256_encrypt(payload, key, bytearray(base_iv), bytearray(1))
    all_hashes = _build_cdn_hashes(payload, hash_block_size)
    # Redirect only supplies the first 2 hashes; remaining must be fetched via GetCdnFileHashes.
    initial_hashes = all_hashes[:2]
    file_token = b"cdn-token-xyz"

    reupload_calls = 0
    hash_fetch_calls = 0
    reupload_triggered = False

    async def origin_handler(_sess: FakeSession, query: Any) -> Any:
        nonlocal reupload_calls, hash_fetch_calls
        if isinstance(query, raw.functions.upload.GetFile):
            assert query.cdn_supported is True
            return raw.types.upload.FileCdnRedirect(
                dc_id=203,
                file_token=file_token,
                encryption_key=key,
                encryption_iv=base_iv,
                file_hashes=initial_hashes,
            )
        if isinstance(query, raw.functions.upload.GetCdnFileHashes):
            assert query.file_token == file_token
            hash_fetch_calls += 1
            return [h for h in all_hashes if h.offset >= query.offset]
        if isinstance(query, raw.functions.upload.ReuploadCdnFile):
            assert query.file_token == file_token
            assert query.request_token == b"req-reupload-1"
            reupload_calls += 1
            # Return only the initial hashes so GetCdnFileHashes MUST be called for later chunks.
            return initial_hashes
        raise AssertionError(f"Unexpected origin query: {query!r}")

    async def cdn_handler(_sess: FakeSession, query: Any) -> Any:
        nonlocal reupload_triggered
        assert isinstance(query, raw.functions.upload.GetCdnFile)
        assert query.file_token == file_token
        if query.offset == chunk_size and not reupload_triggered:
            reupload_triggered = True
            return raw.types.upload.CdnFileReuploadNeeded(request_token=b"req-reupload-1")
        return raw.types.upload.CdnFile(
            bytes=encrypted_payload[query.offset : query.offset + query.limit]
        )

    provider = FakeSessionProvider(
        {2: origin_handler, 203: cdn_handler},
        media_dcs={2},
        origin_handlers={2: origin_handler},
    )
    downloader = MediaPoolDownloader(
        provider,
        connections=2,
        pipeline=2,
        chunk_size=chunk_size,
        allow_cdn=True,
    )

    dest = tmp_path / "cdn_file.mkv"
    metrics = await downloader.download(
        location=_make_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
    )

    assert hashlib.sha256(dest.read_bytes()).hexdigest() == expected_sha256
    assert metrics.is_cdn is True
    assert metrics.dc_id == 203
    assert metrics.total_bytes == len(payload)
    assert reupload_calls == 1
    assert hash_fetch_calls >= 1


async def test_cdn_deferred_hash_verification_with_small_chunks(tmp_path: Path) -> None:
    """When chunk_size < FileHash.limit (e.g. 64 KiB vs 128 KiB), verify post-write SHA-256."""
    chunk_size = 64 * 1024
    hash_block_size = 128 * 1024
    payload = os.urandom(4 * chunk_size + 321)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    key = os.urandom(32)
    base_iv = os.urandom(12) + b"\x00\x00\x00\x00"
    encrypted_payload = kuricrypt.ctr256_encrypt(payload, key, bytearray(base_iv), bytearray(1))
    all_hashes = _build_cdn_hashes(payload, hash_block_size)

    async def origin_handler(_sess: FakeSession, query: Any) -> Any:
        if isinstance(query, raw.functions.upload.GetFile):
            return raw.types.upload.FileCdnRedirect(
                dc_id=203,
                file_token=b"small-chunk-token",
                encryption_key=key,
                encryption_iv=base_iv,
                file_hashes=all_hashes,
            )
        if isinstance(query, raw.functions.upload.GetCdnFileHashes):
            return all_hashes
        raise AssertionError(f"Unexpected origin query: {query!r}")

    async def cdn_handler(_sess: FakeSession, query: Any) -> Any:
        assert isinstance(query, raw.functions.upload.GetCdnFile)
        return raw.types.upload.CdnFile(
            bytes=encrypted_payload[query.offset : query.offset + query.limit]
        )

    provider = FakeSessionProvider({2: origin_handler, 203: cdn_handler})
    downloader = MediaPoolDownloader(
        provider,
        connections=2,
        pipeline=2,
        chunk_size=chunk_size,
        allow_cdn=True,
    )

    dest = tmp_path / "cdn_small_chunks.bin"
    metrics = await downloader.download(
        location=_make_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
    )

    assert hashlib.sha256(dest.read_bytes()).hexdigest() == expected_sha256
    assert metrics.is_cdn is True
    assert metrics.total_bytes == len(payload)


async def test_mtproto_backend_whoami_list_and_download(tmp_path: Path) -> None:
    """End-to-end test of MtprotoBackend methods with mocked Kurigram Client & session pool."""
    from types import SimpleNamespace

    from pyrogram.file_id import FileId, FileType

    from telegram_premium_download.protocol import parse_target

    chunk_size = 64 * 1024
    payload = os.urandom(3 * chunk_size + 555)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    encoded_file_id = FileId(
        file_type=FileType.DOCUMENT,
        dc_id=2,
        media_id=111222,
        access_hash=333444,
        file_reference=b"ref-ok",
    ).encode()

    fake_doc = SimpleNamespace(
        file_id=encoded_file_id,
        file_name="clip.mkv",
        file_size=len(payload),
        mime_type="video/x-matroska",
    )
    fake_msg = SimpleNamespace(
        id=42,
        empty=False,
        chat=SimpleNamespace(id=999),
        caption="Test clip",
        document=fake_doc,
        video=None,
        audio=None,
        animation=None,
        voice=None,
        video_note=None,
        photo=None,
        sticker=None,
    )

    class _FakeStorage:
        async def dc_id(self) -> int:
            return 2

    class _FakeClient:
        is_connected = True
        storage = _FakeStorage()

        async def get_me(self) -> Any:
            return SimpleNamespace(
                id=777,
                username="premium_user",
                first_name="Ada",
                last_name="Lovelace",
                is_premium=True,
            )

        async def get_chat_history(self, chat_id: str, limit: int = 20):
            assert chat_id == "me"
            _ = limit
            yield fake_msg

        async def get_messages(self, chat_id: Any, message_ids: int) -> Any:
            assert chat_id == "me"
            assert message_ids == 42
            return fake_msg

        async def disconnect(self) -> None:
            self.is_connected = False

    async def chunk_handler(_sess: FakeSession, query: Any) -> raw.types.upload.File:
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    settings = Settings(
        api_id=12345,
        api_hash="0123456789abcdef0123456789abcdef",
        mtproto_connections=2,
        mtproto_pipeline=2,
        mtproto_chunk_size=chunk_size,
    )
    backend = MtprotoBackend(settings)
    backend._client = _FakeClient()  # type: ignore[assignment]
    backend._authorized = True
    backend._session_manager = FakeSessionProvider({2: chunk_handler}, media_dcs={2})  # type: ignore[assignment]

    status = await backend.whoami()
    assert status.authorized is True
    assert status.is_premium is True
    assert status.username == "premium_user"
    assert status.dc_id == 2

    items = await backend.list_saved_media(limit=5)
    assert len(items) == 1
    assert items[0].link_hint == "me:42"
    assert items[0].file_name == "clip.mkv"

    result = await backend.download(
        parse_target("me:42"),
        tmp_path,
        no_cache=True,
    )
    assert result.backend == "mtproto"
    assert result.is_premium is True
    assert result.is_media_dc is True
    assert result.dc_id == 2
    assert result.file_path == tmp_path / "clip.mkv"
    assert hashlib.sha256(result.file_path.read_bytes()).hexdigest() == expected_sha256


async def test_cdn_hash_mismatch_raises_and_cleans_up_partial_file(tmp_path: Path) -> None:
    chunk_size = 128 * 1024
    payload = os.urandom(2 * chunk_size)
    key = os.urandom(32)
    base_iv = os.urandom(12) + b"\x00\x00\x00\x00"
    encrypted_payload = bytearray(
        kuricrypt.ctr256_encrypt(payload, key, bytearray(base_iv), bytearray(1))
    )
    # Tamper with 1 byte in the second chunk so SHA-256 verification fails.
    encrypted_payload[chunk_size + 42] ^= 0xFF
    all_hashes = _build_cdn_hashes(payload, chunk_size)

    async def origin_handler(_sess: FakeSession, query: Any) -> Any:
        if isinstance(query, raw.functions.upload.GetFile):
            return raw.types.upload.FileCdnRedirect(
                dc_id=203,
                file_token=b"tampered-token",
                encryption_key=key,
                encryption_iv=base_iv,
                file_hashes=all_hashes,
            )
        raise AssertionError(f"Unexpected origin query: {query!r}")

    async def cdn_handler(_sess: FakeSession, query: Any) -> Any:
        assert isinstance(query, raw.functions.upload.GetCdnFile)
        return raw.types.upload.CdnFile(
            bytes=bytes(encrypted_payload[query.offset : query.offset + query.limit])
        )

    provider = FakeSessionProvider({2: origin_handler, 203: cdn_handler})
    downloader = MediaPoolDownloader(
        provider,
        connections=2,
        pipeline=1,
        chunk_size=chunk_size,
        allow_cdn=True,
    )

    dest = tmp_path / "tampered.bin"
    with pytest.raises(CdnHashMismatchError):
        await downloader.download(
            location=_make_location(),
            dc_id=2,
            file_size=len(payload),
            dest_path=dest,
            file_name=dest.name,
        )

    # Partial file and destination must not exist after failure, and pools must be released.
    assert not dest.exists()
    assert not dest.with_name(f".{dest.name}.tgdl.part").exists()
    assert len(provider.released) == len(provider.acquired)
