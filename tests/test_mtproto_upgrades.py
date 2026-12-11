"""Comprehensive 100% offline unit & integration tests for MTProto wire/pool/resume upgrades."""

from __future__ import annotations

import asyncio
import hashlib
import os
import socket
import sys
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import kuricrypt
import pytest
from pyrogram import errors, raw
from pyrogram.connection import Connection
from pyrogram.connection.transport.tcp.tcp import ABRIDGED_OBFUSCATE_TAG
from pyrogram.crypto import aes, mtproto
from pyrogram.raw.core import Message
from pyrogram.session.session import SessionState

from telegram_premium_download.backends.mtproto_backend import (
    CdnHashMismatchError,
    MediaPoolDownloader,
    MtprotoBackend,
    SessionPoolHandle,
)
from telegram_premium_download.backends.mtproto_pool import (
    AdaptiveWindowController,
    AimdConfig,
    HealthySocketPool,
    HedgeConfig,
    HedgedChunkExecutor,
    SocketHealth,
)
from telegram_premium_download.backends.mtproto_resume import (
    AsyncPwriteWriter,
    ChunkRangeSet,
    FileFingerprint,
    ResumeStateStore,
    part_path_for,
    state_path_for,
)
from telegram_premium_download.backends.mtproto_transport import (
    DEFAULT_SO_RCVBUF,
    DEFAULT_STREAM_LIMIT,
    DownloadSession,
    FastTCPAbridged,
    FastTCPAbridgedO,
    make_fast_protocol_factory,
    tune_tcp_socket,
)
from telegram_premium_download.config import Settings
from telegram_premium_download.models import ProgressEvent


def _make_doc_location(
    *,
    doc_id: int = 555000111,
    access_hash: int = -999888777,
    file_ref: bytes = b"ref-v1",
) -> raw.types.InputDocumentFileLocation:
    return raw.types.InputDocumentFileLocation(
        id=doc_id,
        access_hash=access_hash,
        file_reference=file_ref,
        thumb_size="",
    )


# ---------------------------------------------------------------------------
# 1. Wire Transport Tests (FastTCPAbridgedO, FastTCPAbridged, socket tuning)
# ---------------------------------------------------------------------------


def test_tune_tcp_socket_sets_nodelay_rcvbuf_and_keepalive() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        applied = tune_tcp_socket(sock, rcvbuf=2 * 1024 * 1024)
        assert applied["tcp_nodelay"] is True
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY) != 0
        assert applied["so_keepalive"] is True
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) != 0
        assert applied["so_rcvbuf"] >= 128 * 1024
        if sys.platform == "darwin" and hasattr(socket, "TCP_KEEPALIVE"):
            assert applied.get("tcp_keepalive") == 10
    finally:
        sock.close()


def test_make_fast_protocol_factory_builds_kurigram_compatible_classes() -> None:
    obf_cls = make_fast_protocol_factory(
        obfuscated=True,
        stream_limit=4 * 1024 * 1024,
        rcvbuf=2 * 1024 * 1024,
    )
    plain_cls = make_fast_protocol_factory(
        obfuscated=False,
        stream_limit=2 * 1024 * 1024,
        rcvbuf=1 * 1024 * 1024,
    )
    assert issubclass(obf_cls, FastTCPAbridgedO)
    assert obf_cls.STREAM_LIMIT == 4 * 1024 * 1024
    assert obf_cls.SO_RCVBUF == 2 * 1024 * 1024
    assert issubclass(plain_cls, FastTCPAbridged)
    assert plain_cls.STREAM_LIMIT == 2 * 1024 * 1024
    assert plain_cls.SO_RCVBUF == 1 * 1024 * 1024

    conn = Connection(
        dc_id=2,
        server_address="127.0.0.1",
        port=443,
        test_mode=False,
        protocol_factory=obf_cls,
    )
    assert conn.protocol_factory is obf_cls


async def test_fast_tcp_abridged_o_concurrent_pipelined_sends_preserve_ctr_keystream() -> None:
    """16 concurrent sends over loopback FastTCPAbridgedO must never corrupt AES-CTR order."""
    received_frames: list[bytes] = []
    server_errors: list[BaseException] = []
    server_done = asyncio.Event()
    expected_count = 16

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            nonce = await reader.readexactly(64)
            reversed_tail = bytearray(nonce[55:7:-1])
            # Server decrypts with client's encrypt key and encrypts with client's decrypt key.
            srv_decrypt = (bytes(nonce[8:40]), bytearray(nonce[40:56]), bytearray(1))
            srv_encrypt = (
                bytes(reversed_tail[0:32]),
                bytearray(reversed_tail[32:48]),
                bytearray(1),
            )

            # Advance server decrypt keystream 64 bytes and validate tag at [56:60].
            decrypted_header = aes.ctr256_decrypt(nonce, *srv_decrypt)
            assert decrypted_header[56:60] == ABRIDGED_OBFUSCATE_TAG

            for _ in range(expected_count):
                first_enc = await reader.readexactly(1)
                first = aes.ctr256_decrypt(first_enc, *srv_decrypt)
                if first == b"\x7f":
                    ext_enc = await reader.readexactly(3)
                    ext = aes.ctr256_decrypt(ext_enc, *srv_decrypt)
                    n_words = int.from_bytes(ext, "little")
                else:
                    n_words = first[0]
                body_enc = await reader.readexactly(n_words * 4)
                body = aes.ctr256_decrypt(body_enc, *srv_decrypt)
                received_frames.append(body)

                # Echo the frame back encrypted with server's encrypt stream.
                hdr = (
                    bytes([n_words]) if n_words <= 126 else b"\x7f" + n_words.to_bytes(3, "little")
                )
                writer.write(aes.ctr256_encrypt(hdr + body, *srv_encrypt))
                await writer.drain()
        except BaseException as exc:
            server_errors.append(exc)
        finally:
            server_done.set()
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, limit=DEFAULT_STREAM_LIMIT)
    port = server.sockets[0].getsockname()[1]

    proto_cls = make_fast_protocol_factory(
        obfuscated=True,
        stream_limit=4 * 1024 * 1024,
        rcvbuf=DEFAULT_SO_RCVBUF,
    )
    client_proto = proto_cls(ipv6=False)
    try:
        await client_proto.connect(("127.0.0.1", port))
        assert client_proto.reader is not None
        assert client_proto.reader._limit == 4 * 1024 * 1024
        assert client_proto.socket_options.get("tcp_nodelay") is True

        # Mix small frames (<=126 words) and large frames (>512 KiB, triggering 0x7f + executor).
        frames = [
            (i.to_bytes(4, "little") + os.urandom(60 if i % 4 != 0 else 65_536))
            for i in range(expected_count)
        ]

        # Fire ALL 16 sends concurrently — Kurigram's built-in TCPAbridgedO corrupts CTR here!
        await asyncio.gather(*(client_proto.send(f) for f in frames))

        echoed: list[bytes] = []
        for _ in range(expected_count):
            pkt = await client_proto.recv()
            assert pkt is not None
            echoed.append(pkt)

        await asyncio.wait_for(server_done.wait(), timeout=5.0)
        assert not server_errors, f"Server errors: {server_errors!r}"
        assert set(received_frames) == set(frames)
        assert echoed == received_frames
    finally:
        await client_proto.close()
        server.close()
        await server.wait_closed()


async def test_fast_tcp_abridged_cleartext_large_frame_roundtrip() -> None:
    """FastTCPAbridged sends 0xef marker and handles 1 MiB frames with 4 MiB StreamReader."""
    expected_payload = os.urandom(1024 * 1024)  # 1 MiB

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            marker = await reader.readexactly(1)
            assert marker == b"\xef"
            first = await reader.readexactly(1)
            assert first == b"\x7f"
            ext = await reader.readexactly(3)
            n_words = int.from_bytes(ext, "little")
            body = await reader.readexactly(n_words * 4)
            writer.write(b"\x7f" + n_words.to_bytes(3, "little") + body)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0, limit=DEFAULT_STREAM_LIMIT)
    port = server.sockets[0].getsockname()[1]

    proto = FastTCPAbridged(ipv6=False)
    try:
        await proto.connect(("127.0.0.1", port))
        assert proto.reader is not None
        assert proto.reader._limit == DEFAULT_STREAM_LIMIT
        await proto.send(expected_payload)
        echoed = await proto.recv()
        assert echoed == expected_payload
    finally:
        await proto.close()
        server.close()
        await server.wait_closed()


# ---------------------------------------------------------------------------
# 2. DownloadSession Wire Fixes (send_lock, epoch guard, pending_acks, start)
# ---------------------------------------------------------------------------


def _make_dummy_client() -> Any:
    return SimpleNamespace(
        name="test_client",
        server_time=1_700_000_000.0,
        _set_server_time=lambda _msg_id: None,
        proxy=None,
        init_connection_params=None,
        app_version="1.0",
        device_model="Test",
        system_version="macOS",
        system_lang_code="en",
        lang_pack="",
        lang_code="en",
        no_updates=True,
        connect_handler=None,
        disconnect_handler=None,
        connection_factory=None,
        protocol_factory=FastTCPAbridgedO,
        storage=SimpleNamespace(api_id=lambda: asyncio.sleep(0, result=12345)),
    )


async def test_download_session_send_serializes_msg_id_seq_no_and_checks_epoch() -> None:
    auth_key = os.urandom(256)
    client = _make_dummy_client()
    sess = DownloadSession(
        client=client,
        dc_id=2,
        server_address="127.0.0.1",
        port=443,
        auth_key=auth_key,
        test_mode=False,
        is_media=True,
        auto_restart=False,
    )

    sent_payloads: list[bytes] = []

    class _FakeConn:
        protocol = SimpleNamespace(crypto_executor=None)

        async def send(self, data: bytes) -> None:
            # Yield inside send to verify _send_lock holds ordering across awaits.
            await asyncio.sleep(0.001)
            sent_payloads.append(data)

        async def close(self) -> None:
            pass

    sess.connection = _FakeConn()  # type: ignore[assignment]
    sess._state = SessionState.STARTED
    sess.is_started.set()

    # Fire 12 concurrent sends without awaiting server responses.
    await asyncio.gather(
        *(sess.send(raw.functions.Ping(ping_id=i), wait_response=False) for i in range(12))
    )
    assert len(sent_payloads) == 12

    # Unpack every wire packet and verify strictly monotonic msg_id and non-decreasing seq_no.
    unpacked: list[Message] = []
    for pkt in sent_payloads:
        # Mirror mtproto.pack's outgoing key direction (x=0).
        b = BytesIO(pkt)
        assert b.read(8) == sess.auth_key_id
        msg_key = b.read(16)
        aes_key, aes_iv = mtproto.kdf(auth_key, msg_key, True)
        plain = BytesIO(aes.ige256_decrypt(b.read(), aes_key, aes_iv))
        plain.read(8)  # salt
        assert plain.read(8) == sess.session_id
        unpacked.append(Message.read(plain))

    msg_ids = [m.msg_id for m in unpacked]
    seq_nos = [m.seq_no for m in unpacked]
    assert msg_ids == sorted(msg_ids)
    assert len(set(msg_ids)) == 12
    assert seq_nos == sorted(seq_nos)

    # Verify epoch guard rejects sends if connection rotates mid-send.
    old_conn = sess.connection
    sess._connection_epoch += 1
    sess._state = SessionState.STOPPED
    with pytest.raises(ConnectionResetError):
        await sess.send(raw.functions.Ping(ping_id=99), wait_response=False)

    # Verify send_once fast-fails immediately when session is not STARTED.
    sess.is_started.clear()
    with pytest.raises(ConnectionResetError, match="not started"):
        await sess.send_once(raw.functions.Ping(ping_id=100), timeout=5.0)
    _ = old_conn


async def test_download_session_pending_acks_atomic_swap_avoids_duplicate_and_lost_acks() -> None:
    auth_key = os.urandom(256)
    client = _make_dummy_client()
    sess = DownloadSession(
        client=client,
        dc_id=2,
        server_address="127.0.0.1",
        port=443,
        auth_key=auth_key,
        test_mode=False,
        auto_restart=False,
    )
    sess._state = SessionState.STARTED
    sess.is_started.set()

    ack_batches: list[list[int]] = []
    send_started = asyncio.Event()
    release_send = asyncio.Event()

    async def fake_send(data: Any, wait_response: bool = True, timeout: float = 15.0) -> None:
        _ = (wait_response, timeout)
        if isinstance(data, raw.types.MsgsAck):
            ack_batches.append(list(data.msg_ids))
            send_started.set()
            await release_send.wait()

    sess.send = fake_send  # type: ignore[method-assign]

    # Seed ACKS_THRESHOLD - 1 pending ACKs, then deliver 2 concurrent server messages.
    base_time = int(client.server_time)
    sess.pending_acks.update(
        {(base_time << 32) | (i * 4 + 1) for i in range(1, sess.ACKS_THRESHOLD)}
    )

    def _pack_server_pong(offset: int) -> bytes:
        msg_id = ((base_time + 1) << 32) | (offset * 4 + 1)
        body = raw.types.Pong(msg_id=msg_id, ping_id=offset)
        msg = Message(body, msg_id, seq_no=1, length=len(body.write()))
        data = raw.core.Long(0) + sess.session_id + msg.write()
        padding = os.urandom(-(len(data) + 12) % 16 + 12)
        msg_key = hashlib.sha256(auth_key[96:128] + data + padding).digest()[8:24]
        aes_key, aes_iv = mtproto.kdf(auth_key, msg_key, False)
        return sess.auth_key_id + msg_key + aes.ige256_encrypt(data + padding, aes_key, aes_iv)

    from concurrent.futures import ThreadPoolExecutor

    executor = ThreadPoolExecutor(max_workers=1)
    sess.connection = SimpleNamespace(protocol=SimpleNamespace(crypto_executor=executor))  # type: ignore[assignment]
    try:
        pkt1 = _pack_server_pong(101)
        pkt2 = _pack_server_pong(102)
        t1 = asyncio.create_task(sess.handle_packet(pkt1))
        await asyncio.wait_for(send_started.wait(), timeout=2.0)

        # While t1 is suspended inside await send(MsgsAck), pkt2 arrives!
        t2 = asyncio.create_task(sess.handle_packet(pkt2))
        await t2
        release_send.set()
        await t1

        # Exactly ONE MsgsAck batch was sent (no duplicate storm), and pkt2's msg_id
        # is STILL preserved in pending_acks (not wiped by t1!).
        assert len(ack_batches) == 1
        assert len(ack_batches[0]) == sess.ACKS_THRESHOLD
        expected_pkt2_id = ((base_time + 1) << 32) | (102 * 4 + 1)
        assert expected_pkt2_id in sess.pending_acks
    finally:
        executor.shutdown(wait=False)


async def test_download_session_start_raises_instead_of_zombie_restart() -> None:
    auth_key = os.urandom(256)

    class _FailingConn:
        def __init__(self, **_kwargs: Any) -> None:
            self.closed = False

        async def connect(self) -> None:
            raise ConnectionRefusedError("DC unreachable")

        async def close(self) -> None:
            self.closed = True

    client = _make_dummy_client()
    client.connection_factory = _FailingConn

    sess = DownloadSession(
        client=client,
        dc_id=2,
        server_address="127.0.0.1",
        port=443,
        auth_key=auth_key,
        test_mode=False,
        auto_restart=False,
    )
    with pytest.raises(ConnectionRefusedError):
        await sess.start()

    assert sess.state == SessionState.STOPPED
    assert not sess.is_started.is_set()


# ---------------------------------------------------------------------------
# 3. Dynamic Pool, Burst-Deduplicated AIMD, and Hedged Tail Executor Tests
# ---------------------------------------------------------------------------


class _MockSession:
    def __init__(self, sid: int, *, ready: bool = True) -> None:
        self.sid = sid
        self.stopped = False
        self.state = SessionState.STARTED if ready else SessionState.STOPPED
        self.is_started = asyncio.Event()
        if ready:
            self.is_started.set()

    async def stop(self) -> None:
        self.stopped = True
        self.state = SessionState.STOPPED
        self.is_started.clear()


async def test_healthy_socket_pool_quarantines_and_replaces_dead_socket_in_background() -> None:
    s0 = _MockSession(0)
    s1 = _MockSession(1)
    replacements: list[_MockSession] = []

    async def opener() -> _MockSession:
        await asyncio.sleep(0.01)
        new_sess = _MockSession(100 + len(replacements))
        replacements.append(new_sess)
        return new_sess

    pool = HealthySocketPool([s0, s1], opener=opener, replace_backoff_base=0.01)
    try:
        # Simulate 4 concurrent pipelined requests failing on s0 from 1 TCP reset.
        slot0 = pool.slots[0]
        slot0.in_flight = 4
        orig_sess = slot0.session
        resets = [
            pool.record_failure(slot0, ConnectionResetError("RST"), session=orig_sess)
            for _ in range(4)
        ]
        # Only the FIRST failure counts as the reset; the other 3 are coalesced!
        assert resets == [True, False, False, False]
        assert pool.total_resets == 1
        assert slot0.health in (SocketHealth.QUARANTINED, SocketHealth.REPLACING)

        # Immediately, acquire_slot routes to healthy slot 1 without blocking.
        picked = await pool.acquire_slot()
        assert picked.slot_id == 1
        pool.record_success(picked, 0.05)

        # Wait briefly for background replacement of slot 0 to finish.
        await asyncio.sleep(0.05)
        assert len(replacements) == 1
        assert slot0.health == SocketHealth.HEALTHY
        assert slot0.session is replacements[0]
        assert s0.stopped is True
    finally:
        await pool.close()
        assert replacements[0].stopped is True


async def test_healthy_socket_pool_ignores_non_socket_rpc_errors() -> None:
    s0 = _MockSession(0)
    pool = HealthySocketPool([s0])
    try:
        slot = await pool.acquire_slot()
        was_reset = pool.record_failure(slot, errors.FloodWait(value=2))
        assert was_reset is False
        assert slot.health == SocketHealth.HEALTHY
        assert slot.consecutive_errors == 0
        assert pool.total_resets == 0
    finally:
        await pool.close()


async def test_aimd_burst_deduplication_ramp_and_pool_wide_flood_gate() -> None:
    now = 10.0

    def clock() -> float:
        return now

    sleeps: list[float] = []
    flood_release = asyncio.Event()

    async def controlled_sleep(sec: float) -> None:
        sleeps.append(sec)
        await flood_release.wait()

    cfg = AimdConfig(
        min_window=4,
        initial_window=8,
        max_window=12,
        adaptive=True,
        reset_backoff_factor=0.70,
        backoff_dedup_window_s=0.35,
        increase_cooldown_s=1.50,
    )
    ctrl = AdaptiveWindowController(cfg, clock=clock, sleep_fn=controlled_sleep)
    assert ctrl.target_window == 8

    # 8 clean chunks trigger +1 additive ramp (8 -> 9).
    for _ in range(8):
        ctrl.on_chunk_success(0.10)
    assert ctrl.target_window == 9

    # Burst of 4 simultaneous socket errors within 0.10s reduces ONCE: floor(9 * 0.70) = 6.
    assert ctrl.on_socket_error() is True
    assert ctrl.target_window == 6
    now += 0.05
    assert ctrl.on_socket_error() is False
    now += 0.05
    assert ctrl.on_socket_error() is False
    assert ctrl.target_window == 6

    # During increase_cooldown_s (1.5s), clean chunks do NOT ramp up yet.
    now += 0.5
    for _ in range(10):
        ctrl.on_chunk_success(0.08)
    assert ctrl.target_window == 6

    # After cooldown passes, 6 clean chunks ramp 6 -> 7.
    now += 1.5
    for _ in range(6):
        ctrl.on_chunk_success(0.08)
    assert ctrl.target_window == 7

    # Pool-wide FloodWait gate pauses another worker trying to acquire().
    pause_task = asyncio.create_task(ctrl.pause_for_flood(2.0))
    await asyncio.sleep(0.01)
    assert ctrl.is_flood_paused is True
    assert ctrl.target_window == 4  # Halved & clamped at min_window=4

    acquired_flag = False

    async def waiter() -> None:
        nonlocal acquired_flag
        await ctrl.acquire()
        acquired_flag = True
        ctrl.release()

    w_task = asyncio.create_task(waiter())
    await asyncio.sleep(0.02)
    assert acquired_flag is False  # Blocked by pool-wide flood gate!

    flood_release.set()
    await pause_task
    await asyncio.wait_for(w_task, timeout=1.0)
    assert acquired_flag is True
    assert sleeps == [2.0]


async def test_hedged_chunk_executor_races_distinct_socket_and_cancels_loser() -> None:
    s0 = _MockSession(0)
    s1 = _MockSession(1)
    pool = HealthySocketPool([s0, s1])
    ctrl = AdaptiveWindowController(AimdConfig(min_window=2, initial_window=4, max_window=4))
    # Seed low p50 latency so hedge delay is tight.
    for _ in range(5):
        ctrl.on_chunk_success(0.02)

    executor = HedgedChunkExecutor(
        pool,
        ctrl,
        HedgeConfig(enabled=True, min_delay_s=0.04, p50_multiplier=2.0, max_delay_s=0.2),
    )

    slots_used: list[int] = []
    primary_cancelled = False

    async def fetch_on_slot(slot: Any) -> bytes:
        nonlocal primary_cancelled
        slots_used.append(slot.slot_id)
        if len(slots_used) == 1:
            # First (primary) request stalls!
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                primary_cancelled = True
                raise
            return b"slow"
        # Second (hedged) request returns immediately on a distinct socket!
        await asyncio.sleep(0.005)
        return b"fast-hedge-payload"

    try:
        data, hedge_won = await executor.fetch_chunk(is_tail=True, fetch_on_slot=fetch_on_slot)
        assert data == b"fast-hedge-payload"
        assert hedge_won is True
        assert primary_cancelled is True
        assert len(slots_used) == 2
        assert slots_used[0] != slots_used[1]
        assert executor.hedged_requests == 1
        assert executor.hedged_wins == 1
        # Losing primary slot must NOT be marked degraded/quarantined or leak in_flight!
        assert all(s.in_flight == 0 for s in pool.slots)
        assert all(s.health == SocketHealth.HEALTHY for s in pool.slots)
        assert pool.total_resets == 0
    finally:
        await pool.close()


# ---------------------------------------------------------------------------
# 4. Crash-Safe Resume & Bounded AsyncPwriteWriter Tests
# ---------------------------------------------------------------------------


def test_file_fingerprint_excludes_rotating_file_reference_and_tolerates_dc_migrate() -> None:
    fp1 = FileFingerprint.from_location(
        _make_doc_location(file_ref=b"ref-old"),
        dc_id=2,
        file_size=10_000_000,
        chunk_size=1024 * 1024,
    )
    fp2 = FileFingerprint.from_location(
        _make_doc_location(file_ref=b"ref-rotated-hours-later"),
        dc_id=4,  # FileMigrate DC shift
        file_size=10_000_000,
        chunk_size=1024 * 1024,
    )
    fp_other = FileFingerprint.from_location(
        _make_doc_location(doc_id=999999),
        dc_id=2,
        file_size=10_000_000,
        chunk_size=1024 * 1024,
    )
    assert fp1.matches(fp2) is True
    assert fp1.matches(fp_other) is False


def test_chunk_range_set_coalescing_and_missing_parts() -> None:
    rs = ChunkRangeSet()
    assert rs.add(0) is True
    assert rs.add(2) is True
    assert rs.add(1) is True  # Bridges [0,1) and [2,3) -> [0,3)
    assert rs.add(1) is False  # Duplicate
    assert rs.add(5) is True
    assert rs.to_list() == [[0, 3], [5, 6]]
    assert rs.contains(2) is True
    assert rs.contains(4) is False
    assert rs.missing_parts(7) == [3, 4, 6]
    # 7 parts, 6 full 1000-byte chunks + 250-byte tail = 6250 bytes.
    assert rs.completed_bytes(6250, 1000) == 4000


async def test_resume_state_store_validates_chunk0_sha256_and_rejects_tampering(
    tmp_path: Path,
) -> None:
    dest = tmp_path / "movie.mkv"
    part = part_path_for(dest)
    chunk_size = 64 * 1024
    file_size = 4 * chunk_size + 1234
    chunk0 = os.urandom(chunk_size)

    # Create preallocated .part with valid chunk 0.
    with part.open("wb") as fh:
        fh.truncate(file_size)
        fh.seek(0)
        fh.write(chunk0)

    fp = FileFingerprint.from_location(
        _make_doc_location(), dc_id=2, file_size=file_size, chunk_size=chunk_size
    )
    store = ResumeStateStore(dest, fp, total_parts=5, enabled=True, flush_every_chunks=1)
    store.mark_durable(0, chunk_size, head_sha256=hashlib.sha256(chunk0).hexdigest())
    store.mark_durable(2, chunk_size)
    await store.flush()
    assert state_path_for(dest).exists()

    # Reload with a fresh store -> valid resume!
    store2 = ResumeStateStore(dest, fp, total_parts=5, enabled=True)
    ranges, resumed = store2.load_if_valid(part)
    assert ranges.to_list() == [[0, 1], [2, 3]]
    assert resumed == 2 * chunk_size

    # Tamper 1 byte in chunk 0 of .part -> must reject and wipe stale state file!
    with part.open("r+b") as fh:
        fh.seek(10)
        fh.write(bytes([chunk0[10] ^ 0xFF]))

    store3 = ResumeStateStore(dest, fp, total_parts=5, enabled=True)
    ranges3, resumed3 = store3.load_if_valid(part)
    assert ranges3.completed_count == 0
    assert resumed3 == 0
    assert not state_path_for(dest).exists()


async def test_async_pwrite_writer_enforces_buffer_cap_and_durability_order(
    tmp_path: Path,
) -> None:
    dest = tmp_path / "bounded.bin"
    chunk_size = 64 * 1024
    payload = os.urandom(8 * chunk_size)
    # Tight 128 KiB buffer cap so backpressure MUST engage across 8 × 64 KiB writes.
    writer = AsyncPwriteWriter(
        dest,
        total_size=len(payload),
        max_buffered_bytes=2 * chunk_size,
        io_workers=2,
    )
    writer.open()

    durable_parts: list[int] = []

    def _on_written(part_idx: int, byte_len: int, head_sha: str | None) -> None:
        assert byte_len == chunk_size
        if part_idx == 0:
            assert head_sha == hashlib.sha256(payload[:chunk_size]).hexdigest()
        durable_parts.append(part_idx)

    for idx in reversed(range(8)):
        chunk = payload[idx * chunk_size : (idx + 1) * chunk_size]
        await writer.enqueue_write(idx, idx * chunk_size, chunk, on_written=_on_written)

    final_path = await writer.finalize(actual_size=len(payload), fsync=True)
    assert final_path == dest
    assert writer.peak_buffered_bytes <= 2 * chunk_size
    assert sorted(durable_parts) == list(range(8))
    assert dest.read_bytes() == payload


# ---------------------------------------------------------------------------
# 5. End-to-End Integration Tests (Resets, Tail Hedge, Crash+Resume, Backend)
# ---------------------------------------------------------------------------


class _DynamicFakeSession:
    def __init__(self, handler: Any, *, dc_id: int, sid: int) -> None:
        self._handler = handler
        self.dc_id = dc_id
        self.sid = sid
        self.stopped = False
        self.state = SessionState.STARTED
        self.is_started = asyncio.Event()
        self.is_started.set()

    async def send_once(self, query: Any, *, timeout: float = 10.0) -> Any:
        _ = timeout
        if self.stopped or not self.is_started.is_set():
            raise ConnectionResetError(f"Session {self.sid} is closed")
        return await self._handler(self, query)

    async def invoke(
        self,
        query: Any,
        retries: int = 1,
        timeout: float = 10.0,
        sleep_threshold: float = 0.0,
        retry_delay: float = 0.0,
    ) -> Any:
        _ = (retries, sleep_threshold, retry_delay)
        return await self.send_once(query, timeout=timeout)

    async def stop(self) -> None:
        self.stopped = True
        self.state = SessionState.STOPPED
        self.is_started.clear()


class _DynamicFakeProvider:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self._next_sid = 0
        self.opened_replacements = 0
        self.acquired: list[SessionPoolHandle] = []
        self.released: list[SessionPoolHandle] = []

    async def acquire_pool(
        self,
        dc_id: int,
        connections: int,
        *,
        prefer_media: bool = True,
        is_cdn: bool = False,
    ) -> SessionPoolHandle:
        sessions = []
        for _ in range(connections):
            sessions.append(_DynamicFakeSession(self._handler, dc_id=dc_id, sid=self._next_sid))
            self._next_sid += 1
        handle = SessionPoolHandle(
            dc_id=dc_id,
            sessions=sessions,
            is_media_dc=prefer_media and not is_cdn,
            is_cdn=is_cdn,
            server_address="149.154.167.151",
            port=443,
        )
        self.acquired.append(handle)
        return handle

    async def open_session(
        self,
        dc_id: int,
        *,
        prefer_media: bool = True,
        is_cdn: bool = False,
    ) -> _DynamicFakeSession:
        _ = (prefer_media, is_cdn)
        self.opened_replacements += 1
        sess = _DynamicFakeSession(self._handler, dc_id=dc_id, sid=self._next_sid)
        self._next_sid += 1
        return sess

    async def get_origin_session(self, dc_id: int) -> _DynamicFakeSession:
        return _DynamicFakeSession(self._handler, dc_id=dc_id, sid=-1)

    async def release_pool(self, handle: SessionPoolHandle) -> None:
        for s in handle.sessions:
            await s.stop()
        self.released.append(handle)


async def test_e2e_socket_reset_quarantines_replaces_and_completes(tmp_path: Path) -> None:
    chunk_size = 64 * 1024
    payload = os.urandom(20 * chunk_size + 321)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    async def handler(sess: _DynamicFakeSession, query: Any) -> raw.types.upload.File:
        # Socket 0 dies immediately with ConnectionResetError!
        if sess.sid == 0:
            await sess.stop()
            raise ConnectionResetError("Peer sent TCP RST")
        await asyncio.sleep(0.002)
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    provider = _DynamicFakeProvider(handler)
    downloader = MediaPoolDownloader(
        provider,
        connections=3,
        pipeline=2,
        chunk_size=chunk_size,
        adaptive_window=True,
        hedging=True,
    )
    events: list[ProgressEvent] = []
    dest = tmp_path / "reset_recovery.bin"
    metrics = await downloader.download(
        location=_make_doc_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
        on_progress=events.append,
    )

    assert hashlib.sha256(dest.read_bytes()).hexdigest() == expected_sha256
    assert metrics.resets >= 1
    assert metrics.retries >= 1
    assert provider.opened_replacements >= 1
    assert any(ev.healthy_connections is not None and ev.window_limit is not None for ev in events)


async def test_e2e_tail_hedge_recovers_stalled_final_chunk(tmp_path: Path) -> None:
    chunk_size = 64 * 1024
    payload = os.urandom(6 * chunk_size + 777)
    expected_sha256 = hashlib.sha256(payload).hexdigest()
    last_offset = 6 * chunk_size
    stalled_once = False

    async def handler(_sess: _DynamicFakeSession, query: Any) -> raw.types.upload.File:
        nonlocal stalled_once
        if query.offset == last_offset and not stalled_once:
            stalled_once = True
            await asyncio.sleep(5.0)  # Tail straggler!
        else:
            await asyncio.sleep(0.003)
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    provider = _DynamicFakeProvider(handler)
    downloader = MediaPoolDownloader(
        provider,
        connections=3,
        pipeline=2,
        chunk_size=chunk_size,
        hedging=True,
        hedge_config=HedgeConfig(
            enabled=True,
            min_delay_s=0.05,
            p50_multiplier=2.0,
            max_delay_s=0.2,
        ),
    )

    dest = tmp_path / "hedged_tail.bin"
    metrics = await downloader.download(
        location=_make_doc_location(),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
    )

    assert hashlib.sha256(dest.read_bytes()).hexdigest() == expected_sha256
    assert metrics.hedged_requests >= 1
    assert metrics.hedged_wins >= 1
    assert metrics.total_bytes == len(payload)


async def test_e2e_crash_and_resume_skips_completed_chunks_even_after_ref_rotation(
    tmp_path: Path,
) -> None:
    chunk_size = 64 * 1024
    total_chunks = 10
    payload = os.urandom(total_chunks * chunk_size + 4096)
    expected_sha256 = hashlib.sha256(payload).hexdigest()

    # Run 1: deliver chunks 0..4, then simulate Ctrl+C / CancelledError!
    run1_calls = 0

    async def handler_run1(_sess: _DynamicFakeSession, query: Any) -> raw.types.upload.File:
        nonlocal run1_calls
        part_idx = query.offset // chunk_size
        if part_idx >= 5:
            await asyncio.sleep(0.05)
            raise asyncio.CancelledError("Simulated Ctrl+C")
        run1_calls += 1
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    provider1 = _DynamicFakeProvider(handler_run1)
    downloader1 = MediaPoolDownloader(
        provider1,
        connections=2,
        pipeline=2,
        chunk_size=chunk_size,
        adaptive_window=False,
        resume=True,
    )
    dest = tmp_path / "resumable.mp4"

    with pytest.raises(asyncio.CancelledError):
        await downloader1.download(
            location=_make_doc_location(file_ref=b"ref-run1"),
            dc_id=2,
            file_size=len(payload),
            dest_path=dest,
            file_name=dest.name,
        )

    # Both .tgdl.part and .tgdl.state.json must be preserved on interrupt!
    assert not dest.exists()
    assert part_path_for(dest).exists()
    assert state_path_for(dest).exists()

    # Run 2: resume with a ROTATED file_reference -> must skip already-written chunks!
    run2_offsets: list[int] = []

    async def handler_run2(_sess: _DynamicFakeSession, query: Any) -> raw.types.upload.File:
        run2_offsets.append(query.offset)
        return raw.types.upload.File(
            type=raw.types.storage.FileUnknown(),
            mtime=0,
            bytes=payload[query.offset : query.offset + query.limit],
        )

    provider2 = _DynamicFakeProvider(handler_run2)
    downloader2 = MediaPoolDownloader(
        provider2,
        connections=2,
        pipeline=2,
        chunk_size=chunk_size,
        resume=True,
    )
    events2: list[ProgressEvent] = []
    metrics2 = await downloader2.download(
        location=_make_doc_location(file_ref=b"ref-run2-rotated"),
        dc_id=2,
        file_size=len(payload),
        dest_path=dest,
        file_name=dest.name,
        on_progress=events2.append,
    )

    assert hashlib.sha256(dest.read_bytes()).hexdigest() == expected_sha256
    assert not part_path_for(dest).exists()
    assert not state_path_for(dest).exists()
    assert metrics2.resumed_bytes > 0
    assert len(run2_offsets) < (total_chunks + 1)
    assert events2[-1].downloaded_bytes == len(payload)
    assert events2[-1].resumed_bytes == metrics2.resumed_bytes


async def test_e2e_cdn_hash_mismatch_wipes_part_and_state_even_when_resume_enabled(
    tmp_path: Path,
) -> None:
    chunk_size = 128 * 1024
    payload = os.urandom(3 * chunk_size)
    key = os.urandom(32)
    base_iv = os.urandom(12) + b"\x00\x00\x00\x00"
    encrypted = bytearray(kuricrypt.ctr256_encrypt(payload, key, bytearray(base_iv), bytearray(1)))
    # Corrupt chunk 2 so chunk 0 & 1 succeed and write state, then chunk 2 fails SHA-256!
    encrypted[2 * chunk_size + 7] ^= 0xAA
    hashes = [
        raw.types.FileHash(
            offset=i * chunk_size,
            limit=chunk_size,
            hash=hashlib.sha256(payload[i * chunk_size : (i + 1) * chunk_size]).digest(),
        )
        for i in range(3)
    ]

    async def origin_handler(_sess: Any, query: Any) -> Any:
        if isinstance(query, raw.functions.upload.GetFile):
            return raw.types.upload.FileCdnRedirect(
                dc_id=203,
                file_token=b"tok-corrupt",
                encryption_key=key,
                encryption_iv=base_iv,
                file_hashes=hashes,
            )
        raise AssertionError(f"Unexpected origin query: {query!r}")

    async def cdn_handler(_sess: Any, query: Any) -> Any:
        if query.offset == 2 * chunk_size:
            await asyncio.sleep(0.02)
        return raw.types.upload.CdnFile(
            bytes=bytes(encrypted[query.offset : query.offset + query.limit])
        )

    class _CdnProvider:
        async def acquire_pool(
            self,
            dc_id: int,
            connections: int,
            *,
            prefer_media: bool = True,
            is_cdn: bool = False,
        ) -> SessionPoolHandle:
            h = cdn_handler if is_cdn else origin_handler
            return SessionPoolHandle(
                dc_id=dc_id,
                sessions=[_DynamicFakeSession(h, dc_id=dc_id, sid=i) for i in range(connections)],
                is_media_dc=prefer_media and not is_cdn,
                is_cdn=is_cdn,
            )

        async def get_origin_session(self, dc_id: int) -> _DynamicFakeSession:
            return _DynamicFakeSession(origin_handler, dc_id=dc_id, sid=-1)

        async def release_pool(self, handle: SessionPoolHandle) -> None:
            for s in handle.sessions:
                await s.stop()

    downloader = MediaPoolDownloader(
        _CdnProvider(),
        connections=2,
        pipeline=1,
        chunk_size=chunk_size,
        allow_cdn=True,
        resume=True,
    )
    dest = tmp_path / "corrupt_cdn.bin"
    with pytest.raises(CdnHashMismatchError):
        await downloader.download(
            location=_make_doc_location(),
            dc_id=2,
            file_size=len(payload),
            dest_path=dest,
            file_name=dest.name,
        )

    assert not dest.exists()
    assert not part_path_for(dest).exists()
    assert not state_path_for(dest).exists()


def test_mtproto_backend_build_client_wires_fast_protocol_factory_and_no_updates(
    tmp_path: Path,
) -> None:
    s_obf = Settings(
        api_id=12345,
        api_hash="0123456789abcdef0123456789abcdef",
        data_dir=tmp_path / "d1",
        mtproto_obfuscated=True,
        mtproto_stream_limit=4 * 1024 * 1024,
        mtproto_rcvbuf=2 * 1024 * 1024,
    )
    b_obf = MtprotoBackend(s_obf)
    c_obf = b_obf._build_client()
    assert c_obf.no_updates is True
    assert issubclass(c_obf.protocol_factory, FastTCPAbridgedO)
    assert c_obf.protocol_factory.STREAM_LIMIT == 4 * 1024 * 1024
    assert c_obf.protocol_factory.SO_RCVBUF == 2 * 1024 * 1024

    s_plain = Settings(
        api_id=12345,
        api_hash="0123456789abcdef0123456789abcdef",
        data_dir=tmp_path / "d2",
        mtproto_obfuscated=False,
        mtproto_stream_limit=2 * 1024 * 1024,
        mtproto_rcvbuf=1 * 1024 * 1024,
    )
    b_plain = MtprotoBackend(s_plain)
    c_plain = b_plain._build_client()
    assert issubclass(c_plain.protocol_factory, FastTCPAbridged)
    assert c_plain.protocol_factory.STREAM_LIMIT == 2 * 1024 * 1024
    assert c_plain.protocol_factory.SO_RCVBUF == 1 * 1024 * 1024
