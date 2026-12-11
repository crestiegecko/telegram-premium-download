"""High-throughput, lock-safe MTProto TCP transport and download session.

Fixes the wire-level bottlenecks and concurrency bugs diagnosed in Kurigram 2.2.x
without modifying any files in ``.venv``:

1. ``FastTCPAbridged`` / ``FastTCPAbridgedO`` (subclassing ``pyrogram.connection.transport.TCP``):
   - Passes ``limit=4 MiB`` (configurable) to ``asyncio.open_connection`` so
     ``StreamReader`` never pauses TCP reads every 64 KiB.
   - Replaces Kurigram's ``O(N^2)`` ``data += chunk`` + per-read ``wait_for`` loop
     with a single ``await asyncio.wait_for(reader.readexactly(n), timeout=...)``.
   - Tunes socket options immediately after connect: ``TCP_NODELAY=1``,
     ``SO_RCVBUF`` (2 MiB default, graceful fallback on OS clamp), and macOS
     ``TCP_KEEPALIVE`` (when ``TCP_KEEPIDLE`` is absent) + ``SO_KEEPALIVE=1``.
   - Encrypts Obfuscated2 AES-256-CTR payloads **strictly inside ``self.lock``**
     after ``marker_event`` so concurrent pipelined writes can never desync the
     CTR keystream (fixing the fatal bug in Kurigram's built-in ``TCPAbridgedO``).

2. ``DownloadSession`` (subclassing ``pyrogram.session.Session``):
   - Serializes ``msg_factory.create()`` + inline ``mtproto.pack()`` +
     ``connection.send()`` under a single ``_send_lock`` with a connection-epoch
     guard, eliminating ``(msg_id, seq_no)`` out-of-order races, stale-socket
     writes after restart, and 1 MiB ``unpack`` head-of-line blocking.
   - Keeps ``CRYPTO_EXECUTOR_WORKERS = 1`` for inbound ``mtproto.unpack``.
   - Fixes the ``pending_acks`` concurrency race via atomic swap before sending.
   - Uses a lock-free, non-mutating server-time check in ``handle_packet``.
   - Raises on ``start()`` failure (``START_TIMEOUT = 6.0``) instead of returning
     silently with an unstarted zombie session.
   - Keeps ``ping_worker`` non-disruptive (no 5 s ``GetFutureSalts`` stall).
   - Exposes ``send_once(query, timeout=...)`` so pool schedulers immediately see
     socket/timeout/flood failures without ``Session.invoke()``'s 15 s freeze.
"""

from __future__ import annotations

import asyncio
import bisect
import logging
import os
import socket
import struct
from io import BytesIO
from typing import TYPE_CHECKING, Any, ClassVar

import pyrogram
from pyrogram import raw, utils
from pyrogram.connection.proxy import SOCKS4Proxy, client_proxy_address
from pyrogram.connection.transport.tcp.tcp import (
    ABRIDGED_OBFUSCATE_TAG,
    TCP,
    CipherArgs,
    _is_ipv6_literal,
    finalize_obfuscated2_tag,
    generate_obfuscated2_nonce,
)
from pyrogram.crypto import aes, mtproto
from pyrogram.errors import (
    BadMsgNotification,
    RPCError,
    SecurityCheckMismatch,
)
from pyrogram.raw.all import layer
from pyrogram.raw.core import FutureSalts, Int, MsgContainer, TLObject
from pyrogram.session.session import (
    AuthKeyNotFound,
    InvalidDC,
    Result,
    Session,
    SessionState,
    TransportError,
    TransportFlood,
)

if TYPE_CHECKING:
    from pyrogram.connection.proxy import Proxy

log = logging.getLogger(__name__)

DEFAULT_STREAM_LIMIT = 4 * 1024 * 1024  # 4 MiB StreamReader high-water mark
DEFAULT_SO_RCVBUF = 2 * 1024 * 1024  # 2 MiB TCP receive buffer
INLINE_CRYPTO_THRESHOLD = 4096  # Run <= 4 KiB CTR/MTProto crypto inline (no executor hop)


def silence_pyrogram_transport_logs(level: int = logging.CRITICAL) -> dict[str, int]:
    """Raise noisy Kurigram TCP/session logger thresholds and return prior levels."""
    logger_names = (
        "pyrogram.connection.transport.tcp.tcp",
        "pyrogram.connection.connection",
        "pyrogram.session.session",
    )
    previous: dict[str, int] = {}
    for name in logger_names:
        logger = logging.getLogger(name)
        previous[name] = logger.level
        logger.setLevel(level)
    return previous


def tune_tcp_socket(
    sock: socket.socket,
    *,
    rcvbuf: int = DEFAULT_SO_RCVBUF,
    keepidle: int = 10,
    keepintvl: int = 5,
    keepcnt: int = 3,
) -> dict[str, int | bool]:
    """Apply low-latency / high-throughput TCP socket options with graceful fallback.

    Sets ``TCP_NODELAY=1``, ``SO_RCVBUF``, and ``SO_KEEPALIVE=1`` (using macOS
    ``TCP_KEEPALIVE`` when ``TCP_KEEPIDLE`` is unavailable).
    """
    applied: dict[str, int | bool] = {}

    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        applied["tcp_nodelay"] = True
    except OSError as exc:
        log.debug("Could not set TCP_NODELAY: %s", exc)
        applied["tcp_nodelay"] = False

    if rcvbuf > 0:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(rcvbuf))
            applied["so_rcvbuf"] = int(sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF))
        except OSError as exc:
            log.debug("Could not set SO_RCVBUF=%s: %s", rcvbuf, exc)

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        applied["so_keepalive"] = True

        if hasattr(socket, "TCP_KEEPIDLE"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, keepidle)
            applied["tcp_keepidle"] = keepidle
        elif hasattr(socket, "TCP_KEEPALIVE"):
            # macOS / Darwin exposes TCP_KEEPALIVE instead of TCP_KEEPIDLE.
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPALIVE, keepidle)
            applied["tcp_keepalive"] = keepidle

        if hasattr(socket, "TCP_KEEPINTVL"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, keepintvl)
            applied["tcp_keepintvl"] = keepintvl

        if hasattr(socket, "TCP_KEEPCNT"):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, keepcnt)
            applied["tcp_keepcnt"] = keepcnt
    except OSError as exc:
        log.debug("Could not configure TCP keepalive: %s", exc)

    return applied


class _FastTCPBase(TCP):
    """Shared high-speed TCP transport base with 4 MiB StreamReader & lock-safe CTR."""

    OBFUSCATE_TAG: ClassVar[bytes | None] = ABRIDGED_OBFUSCATE_TAG
    STREAM_LIMIT: ClassVar[int] = DEFAULT_STREAM_LIMIT
    SO_RCVBUF: ClassVar[int] = DEFAULT_SO_RCVBUF
    RECV_TIMEOUT: ClassVar[float] = 10.0

    def __init__(
        self,
        ipv6: bool = False,
        proxy: Proxy | None = None,
        crypto_executor_workers: int = 1,
        dc_id: int | None = None,
    ) -> None:
        super().__init__(
            ipv6=ipv6,
            proxy=proxy,
            crypto_executor_workers=crypto_executor_workers,
            dc_id=dc_id,
        )
        self._executor_closed = False
        self.socket_options: dict[str, int | bool] = {}

    @classmethod
    def _encode_abridged(cls, data: bytes) -> bytes:
        length = len(data) // 4
        header = bytes([length]) if length <= 126 else b"\x7f" + length.to_bytes(3, "little")
        return header + data

    async def _connect_via_direct(
        self, destination: tuple[str, int], *, family: int | None = None
    ) -> None:
        host, port = destination
        if family is None:
            family = socket.AF_INET6 if self.ipv6 else socket.AF_INET

        self.reader, self.writer = await asyncio.open_connection(
            host=host,
            port=port,
            family=family,
            limit=self.STREAM_LIMIT,
        )
        raw_socket = self.writer.get_extra_info("socket")
        if raw_socket is not None:
            self.socket_options = tune_tcp_socket(raw_socket, rcvbuf=self.SO_RCVBUF)

    async def _connect_via_proxy(self, destination: tuple[str, int]) -> None:
        dest_host, dest_port = destination
        if isinstance(self.proxy, SOCKS4Proxy) and _is_ipv6_literal(dest_host):
            msg = (
                f"SOCKS4 has no IPv6 address type, so {self.proxy.hostname}:{self.proxy.port} "
                f"cannot dial the DC at [{dest_host}]:{dest_port}; build the Client with "
                f"ipv6=False, or use a SOCKS5 proxy"
            )
            raise ValueError(msg)

        proxy = await self._build_proxy()
        try:
            sock = await proxy.connect(
                dest_host=dest_host,
                dest_port=dest_port,
                timeout=self.TIMEOUT,
            )
        except Exception as exc:
            ipv6_route_error = self._missing_ipv6_route_error(
                exc,
                destination_host=dest_host,
                destination_port=dest_port,
            )
            if ipv6_route_error is not None:
                raise ipv6_route_error from exc
            raise

        self.socket_options = tune_tcp_socket(sock, rcvbuf=self.SO_RCVBUF)
        self.reader, self.writer = await asyncio.open_connection(
            sock=sock,
            limit=self.STREAM_LIMIT,
        )

    async def _recv_from_socket(self, length: int) -> bytes | None:
        reader = self.reader
        if reader is None:
            return None
        if length <= 0:
            return b""
        try:
            return await asyncio.wait_for(
                reader.readexactly(length),
                timeout=self.RECV_TIMEOUT,
            )
        except (asyncio.IncompleteReadError, TimeoutError, OSError) as exc:
            log.debug("Socket recv(%d) ended: %s %s", length, type(exc).__name__, exc)
            return None

    async def _recv_raw(self, length: int) -> bytes | None:
        if self._web_carrier is not None:
            data = await self._web_carrier.recv(length)
        elif self._records is not None:
            data = await self._records.recv(length)
        else:
            data = await self._recv_from_socket(length)

        if data is not None and self._decrypt is not None:
            if len(data) <= INLINE_CRYPTO_THRESHOLD:
                data = aes.ctr256_decrypt(data, *self._decrypt)
            else:
                data = await asyncio.get_running_loop().run_in_executor(
                    self.crypto_executor,
                    aes.ctr256_decrypt,
                    data,
                    *self._decrypt,
                )
        return data

    async def _recv_abridged(self) -> bytes | None:
        first = await self._recv_raw(1)
        if first is None:
            return None
        if first == b"\x7f":
            ext = await self._recv_raw(3)
            if ext is None:
                return None
            length_words = int.from_bytes(ext, "little")
        else:
            length_words = first[0]
        return await self._recv_raw(length_words * 4)

    async def _send_raw(
        self,
        data: bytes,
        *,
        wait_for_marker: bool = True,
        encrypt: bool = True,
    ) -> None:
        """Write bytes strictly serialized under ``self.lock``.

        CRITICAL: When ``self._encrypt`` is set, stateful AES-256-CTR encryption
        runs strictly **inside** ``self.lock`` and **after** ``marker_event.wait()``,
        guaranteeing concurrent pipelined sends can never interleave keystream order.
        """
        async with self.lock:
            if wait_for_marker:
                try:
                    await asyncio.wait_for(self.marker_event.wait(), timeout=self.TIMEOUT)
                except TimeoutError as exc:
                    raise TimeoutError("Timed out waiting for TCP marker event") from exc

            if self._web_carrier is None and (self.writer is None or self.writer.is_closing()):
                raise ConnectionResetError("TCP transport writer is closed")

            payload = data
            if encrypt and self._encrypt is not None:
                if len(payload) <= INLINE_CRYPTO_THRESHOLD:
                    payload = aes.ctr256_encrypt(payload, *self._encrypt)
                else:
                    payload = await asyncio.get_running_loop().run_in_executor(
                        self.crypto_executor,
                        aes.ctr256_encrypt,
                        payload,
                        *self._encrypt,
                    )

            try:
                if self._web_carrier is not None:
                    await self._web_carrier.send(payload)
                else:
                    assert self.writer is not None
                    if self._records is not None:
                        payload = self._records.wrap(payload)
                    self.writer.write(payload)
                    await self.writer.drain()
            except ConnectionResetError:
                log.debug("TCP send failed with ConnectionResetError")
                raise
            except Exception as exc:
                log.debug("TCP send failed: %s %s", type(exc).__name__, exc)
                if isinstance(exc, OSError):
                    raise
                raise OSError(str(exc)) from exc

    async def close(self) -> None:
        try:
            await super().close()
        finally:
            if not self._executor_closed:
                self._executor_closed = True
                try:
                    self.crypto_executor.shutdown(wait=False)
                except Exception:
                    pass


class FastTCPAbridged(_FastTCPBase):
    """High-speed cleartext TCP Abridged transport (4 MiB StreamReader, readexactly)."""

    async def connect(self, address: tuple[str, int]) -> None:
        self.marker_event.clear()
        await super().connect(address)
        if not self.opens_with_obfuscated2_header:
            await self._send_raw(b"\xef", wait_for_marker=False, encrypt=False)
        self.marker_event.set()

    async def send(self, data: bytes, wait_for_marker: bool = True) -> None:
        await self._send_raw(
            self._encode_abridged(data),
            wait_for_marker=wait_for_marker,
            encrypt=True,
        )

    async def recv(self, length: int = 0) -> bytes | None:
        _ = length
        return await self._recv_abridged()


class FastTCPAbridgedO(_FastTCPBase):
    """High-speed, lock-safe Obfuscated2 TCP Abridged transport.

    Fixes Kurigram's built-in ``TCPAbridgedO`` keystream corruption bug by running
    ``aes.ctr256_encrypt`` strictly inside ``self.lock`` after handshake completion.
    """

    async def connect(self, address: tuple[str, int]) -> None:
        self.marker_event.clear()
        await super().connect(address)

        if not self.opens_with_obfuscated2_header:
            nonce = generate_obfuscated2_nonce()
            nonce[56:60] = ABRIDGED_OBFUSCATE_TAG
            if self.dc_id is not None:
                nonce[60:62] = struct.pack("<h", int(self.dc_id))
            reversed_tail = bytearray(nonce[55:7:-1])

            encrypt: CipherArgs = (
                bytes(nonce[8:40]),
                bytearray(nonce[40:56]),
                bytearray(1),
            )
            decrypt: CipherArgs = (
                bytes(reversed_tail[0:32]),
                bytearray(reversed_tail[32:48]),
                bytearray(1),
            )
            nonce[56:64] = finalize_obfuscated2_tag(nonce, encrypt=encrypt)

            async with self.lock:
                if self.writer is None or self.writer.is_closing():
                    raise ConnectionResetError("TCP writer closed before Obfuscated2 handshake")
                try:
                    self.writer.write(bytes(nonce))
                    await self.writer.drain()
                except Exception as exc:
                    if isinstance(exc, OSError):
                        raise
                    raise OSError(str(exc)) from exc
                self._encrypt = encrypt
                self._decrypt = decrypt

        self.marker_event.set()

    async def send(self, data: bytes, wait_for_marker: bool = True) -> None:
        if self._encrypt is None:
            raise RuntimeError("FastTCPAbridgedO.send() requires connect() to have completed first")
        await self._send_raw(
            self._encode_abridged(data),
            wait_for_marker=wait_for_marker,
            encrypt=True,
        )

    async def recv(self, length: int = 0) -> bytes | None:
        _ = length
        if self._decrypt is None:
            raise RuntimeError("FastTCPAbridgedO.recv() requires connect() to have completed first")
        return await self._recv_abridged()


PADDED_INTERMEDIATE_OBFUSCATE_TAG = b"\xdd\xdd\xdd\xdd"


class FastTCPPaddedIntermediateO(_FastTCPBase):
    """High-speed, lock-safe Obfuscated2 PaddedIntermediate (`0xDDDDDDDD`) transport.

    Matches TDLib's default wire framing while keeping 4 MiB StreamReader,
    single `readexactly(n)`, socket tuning, and lock-serialized CTR encryption.
    """

    OBFUSCATE_TAG: ClassVar[bytes | None] = PADDED_INTERMEDIATE_OBFUSCATE_TAG

    async def connect(self, address: tuple[str, int]) -> None:
        self.marker_event.clear()
        await super().connect(address)

        if not self.opens_with_obfuscated2_header:
            nonce = generate_obfuscated2_nonce()
            nonce[56:60] = PADDED_INTERMEDIATE_OBFUSCATE_TAG
            if self.dc_id is not None:
                nonce[60:62] = struct.pack("<h", int(self.dc_id))
            reversed_tail = bytearray(nonce[55:7:-1])

            encrypt: CipherArgs = (
                bytes(nonce[8:40]),
                bytearray(nonce[40:56]),
                bytearray(1),
            )
            decrypt: CipherArgs = (
                bytes(reversed_tail[0:32]),
                bytearray(reversed_tail[32:48]),
                bytearray(1),
            )
            nonce[56:64] = finalize_obfuscated2_tag(nonce, encrypt=encrypt)

            async with self.lock:
                if self.writer is None or self.writer.is_closing():
                    raise ConnectionResetError("TCP writer closed before Obfuscated2 handshake")
                try:
                    self.writer.write(bytes(nonce))
                    await self.writer.drain()
                except Exception as exc:
                    if isinstance(exc, OSError):
                        raise
                    raise OSError(str(exc)) from exc
                self._encrypt = encrypt
                self._decrypt = decrypt

        self.marker_event.set()

    async def send(self, data: bytes, wait_for_marker: bool = True) -> None:
        if self._encrypt is None:
            raise RuntimeError(
                "FastTCPPaddedIntermediateO.send() requires connect() to have completed first"
            )
        pad_len = os.urandom(1)[0] % 16
        pad = os.urandom(pad_len) if pad_len else b""
        framed = struct.pack("<I", len(data) + pad_len) + data + pad
        await self._send_raw(framed, wait_for_marker=wait_for_marker, encrypt=True)

    async def recv(self, length: int = 0) -> bytes | None:
        _ = length
        if self._decrypt is None:
            raise RuntimeError(
                "FastTCPPaddedIntermediateO.recv() requires connect() to have completed first"
            )
        header = await self._recv_raw(4)
        if header is None:
            return None
        packet_len = struct.unpack("<I", header)[0]
        body = await self._recv_raw(packet_len)
        if body is None:
            return None
        if len(body) > 4:
            trim = len(body) % 4
            if trim:
                body = body[:-trim]
        return body


def make_fast_protocol_factory(
    *,
    obfuscated: bool = True,
    framing: str = "abridged",
    stream_limit: int = DEFAULT_STREAM_LIMIT,
    rcvbuf: int = DEFAULT_SO_RCVBUF,
    recv_timeout: float = 10.0,
) -> type[TCP]:
    """Create a Kurigram-compatible ``protocol_factory`` class with custom buffer settings."""
    if obfuscated and framing == "padded":
        base_cls: type[_FastTCPBase] = FastTCPPaddedIntermediateO
        cls_name = "FastTCPPaddedIntermediateO"
    elif obfuscated:
        base_cls = FastTCPAbridgedO
        cls_name = "FastTCPAbridgedO"
    else:
        base_cls = FastTCPAbridged
        cls_name = "FastTCPAbridged"
    return type(
        cls_name,
        (base_cls,),
        {
            "STREAM_LIMIT": int(stream_limit),
            "SO_RCVBUF": int(rcvbuf),
            "RECV_TIMEOUT": float(recv_timeout),
        },
    )


class DownloadSession(Session):
    """Hardened ``pyrogram.session.Session`` subclass for high-speed media pools.

    Eliminates all Kurigram ``Session`` wire bugs:
      - Strict ``_send_lock`` + connection epoch guard around ``msg_factory.create()``
        + inline ``mtproto.pack()`` + ``connection.send()`` (no HoL blocking behind
        1 MiB ``mtproto.unpack`` and no stale-socket writes across restarts).
      - Atomic ``pending_acks`` swap prior to ``MsgsAck`` send.
      - Lock-free, non-mutating server-time validation in ``handle_packet``.
      - ``START_TIMEOUT = 6.0`` and hard re-raise on ``start()`` failure (zero
        unstarted zombies in the pool).
      - Non-disruptive ``ping_worker`` (15 s interval, skips 5 s ``GetFutureSalts``).
      - Fast ``send_once()`` that surfaces exact errors immediately to pool schedulers.
    """

    START_TIMEOUT = 6.0
    STOP_TIMEOUT = 2.0
    PING_INTERVAL = 15.0
    CRYPTO_EXECUTOR_WORKERS = 1

    def __init__(
        self,
        client: pyrogram.Client,
        dc_id: int,
        server_address: str,
        port: int,
        auth_key: bytes,
        test_mode: bool,
        is_media: bool = False,
        is_cdn: bool = False,
        *,
        auto_restart: bool = False,
    ) -> None:
        super().__init__(
            client=client,
            dc_id=dc_id,
            server_address=server_address,
            port=port,
            auth_key=auth_key,
            test_mode=test_mode,
            is_media=is_media,
            is_cdn=is_cdn,
        )
        self._send_lock = asyncio.Lock()
        self._connection_epoch: int = 0
        self._auto_restart: bool = auto_restart
        self._stop_exception: Exception | None = None
        self.last_transport_error: Exception | None = None

    async def start(self) -> None:
        if self._state in (SessionState.STARTED, SessionState.STARTING):
            return

        await self._set_state(SessionState.STARTING)
        self._stop_exception = None
        self.last_transport_error = None
        self._connection_epoch += 1

        self.connection = self.client.connection_factory(
            dc_id=self.dc_id,
            server_address=self.server_address,
            port=self.port,
            test_mode=self.test_mode,
            proxy=self.client.proxy,
            media=self.is_media,
            protocol_factory=self.client.protocol_factory,
            crypto_executor_workers=self.CRYPTO_EXECUTOR_WORKERS,
        )

        try:
            await self.connection.connect()
            self.recv_task = asyncio.create_task(self.recv_worker())

            await self.send(raw.functions.Ping(ping_id=0), timeout=self.START_TIMEOUT)

            init_connection_params = self.client.init_connection_params
            proxy_address = client_proxy_address(self.client.proxy)
            client_proxy: raw.types.InputClientProxy | None = None
            if proxy_address is not None:
                client_proxy = raw.types.InputClientProxy(
                    address=proxy_address.hostname,
                    port=proxy_address.port,
                )
            if isinstance(init_connection_params, dict):
                init_connection_params = utils.obj_to_jsonvalue(init_connection_params)

            if not self.is_cdn:
                await self.send(
                    raw.functions.InvokeWithLayer(
                        layer=layer,
                        query=raw.functions.InitConnection(
                            api_id=await self.client.storage.api_id(),
                            app_version=self.client.app_version,
                            device_model=self.client.device_model,
                            system_version=self.client.system_version,
                            system_lang_code=self.client.system_lang_code,
                            lang_pack=self.client.lang_pack,
                            lang_code=self.client.lang_code,
                            query=raw.functions.help.GetConfig(),
                            params=init_connection_params,
                            proxy=client_proxy,
                        ),
                    ),
                    timeout=self.START_TIMEOUT,
                )

            self.ping_task = asyncio.create_task(self.ping_worker())
        except BaseException:
            # Never swallow start failures or leave unstarted zombies in the pool.
            await self.stop()
            raise

        await self._set_state(SessionState.STARTED)
        self.is_started.set()

        if callable(self.client.connect_handler):
            try:
                await self.client.connect_handler(self.client, self)
            except Exception as exc:
                log.debug("connect_handler error: %s", exc)

    async def _stop(self) -> None:
        if self._state in (SessionState.STOPPED, SessionState.STOPPING):
            return

        await self._set_state(SessionState.STOPPING)
        # Advance epoch immediately so any coroutine waiting on _send_lock aborts.
        self._connection_epoch += 1
        self.ignore_count = 0
        self.is_started.clear()
        self.stored_msg_ids.clear()

        waiter_exc = self._stop_exception or ConnectionResetError(
            "Session stopped before an answer arrived"
        )
        for result in self.results.values():
            result.exception = waiter_exc
            result.event.set()
        self.results.clear()

        self.ping_task_event.set()
        current_task = asyncio.current_task()
        if self.ping_task is not None:
            if self.ping_task is not current_task:
                await self._wait_worker(self.ping_task)
            self.ping_task = None
        self.ping_task_event.clear()

        if self.connection is not None:
            try:
                await self.connection.close()
            except Exception as exc:
                log.debug("Error closing DownloadSession connection: %s", exc)

        if self.recv_task is not None:
            if self.recv_task is not current_task:
                await self._wait_worker(self.recv_task)
            self.recv_task = None

        await self._wait_pending_tasks()
        await self._set_state(SessionState.STOPPED)

        if callable(self.client.disconnect_handler):
            try:
                await self.client.disconnect_handler(self.client, self)
            except Exception as exc:
                log.debug("disconnect_handler error: %s", exc)

    def _trigger_failure_recovery(self, exc: Exception) -> None:
        self.last_transport_error = exc
        self._stop_exception = exc
        if self._auto_restart and not self._must_stay_stopped:
            asyncio.create_task(self.restart())
        else:
            asyncio.create_task(self._stop())

    async def send(
        self,
        data: TLObject,
        wait_response: bool = True,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> Any:
        pending_result: Result | None = None
        msg_id: int | None = None

        async with self._send_lock:
            conn = self.connection
            epoch = self._connection_epoch
            if conn is None or self._state in (SessionState.STOPPING, SessionState.STOPPED):
                raise ConnectionResetError("DownloadSession connection is closed")

            message = await self.msg_factory.create(data)
            msg_id = message.msg_id

            if wait_response:
                pending_result = Result()
                self.results[msg_id] = pending_result

            try:
                # Inline mtproto.pack (~6.7 us for outbound RPCs): zero thread-pool hop
                # and zero head-of-line blocking behind 2 ms 1 MiB inbound mtproto.unpack.
                payload = mtproto.pack(
                    message,
                    self._current_salt(self.client.server_time),
                    self.session_id,
                    self.auth_key,
                    self.auth_key_id,
                )

                # Epoch check guarantees stale (msg_id, seq_no) is never written to a
                # restarted or replaced socket.
                if self._connection_epoch != epoch or self.connection is not conn:
                    raise ConnectionResetError("DownloadSession connection rotated mid-send")

                await conn.send(payload)
            except BaseException:
                self.results.pop(msg_id, None)
                raise

        if pending_result is None:
            return None

        try:
            try:
                await asyncio.wait_for(pending_result.event.wait(), timeout)
            except TimeoutError:
                pass
        finally:
            if msg_id is not None:
                self.results.pop(msg_id, None)

        if pending_result.exception is not None:
            raise pending_result.exception

        result = pending_result.value
        if result is None:
            raise TimeoutError("Request timed out")

        if isinstance(result, raw.types.RpcError):
            if isinstance(
                data, (raw.functions.InvokeWithoutUpdates, raw.functions.InvokeWithTakeout)
            ):
                data = data.query
            RPCError.raise_it(result, type(data))

        if isinstance(result, raw.types.BadMsgNotification):
            raise BadMsgNotification(result.error_code)

        if isinstance(result, raw.types.BadServerSalt):
            return await self.send(data, wait_response=wait_response, timeout=timeout)

        return result

    async def send_once(
        self,
        query: TLObject,
        *,
        timeout: float = Session.WAIT_TIMEOUT,
    ) -> Any:
        """Send a single RPC immediately without ``Session.invoke()``'s 15 s restart wait."""
        if (
            self._state != SessionState.STARTED
            or not self.is_started.is_set()
            or self.connection is None
        ):
            raise ConnectionResetError("DownloadSession is not started")
        return await self.send(query, wait_response=True, timeout=timeout)

    async def handle_packet(self, packet: bytes) -> None:
        conn = self.connection
        if conn is None or conn.protocol is None:
            return

        try:
            data = await asyncio.get_running_loop().run_in_executor(
                conn.protocol.crypto_executor,
                mtproto.unpack,
                BytesIO(packet),
                self.session_id,
                self.auth_key,
                self.auth_key_id,
            )
        except ValueError as exc:
            log.debug("DownloadSession unpack ValueError: %s", exc)
            self._trigger_failure_recovery(ConnectionResetError(str(exc)))
            return

        messages = data.body.messages if isinstance(data.body, MsgContainer) else [data]

        for msg in messages:
            clock_is_off: bool = (
                isinstance(msg.body, raw.types.BadMsgNotification)
                and msg.body.error_code in BadMsgNotification.CLOCK_CODES
            )

            if msg.seq_no == 0 or clock_is_off:
                self.client._set_server_time(msg.msg_id)

            if clock_is_off:
                self.msg_factory.reset_message_identity()

            if msg.seq_no % 2 != 0:
                if msg.msg_id in self.pending_acks:
                    continue
                self.pending_acks.add(msg.msg_id)

            try:
                if len(self.stored_msg_ids) > Session.STORED_MSG_IDS_MAX_SIZE:
                    del self.stored_msg_ids[: Session.STORED_MSG_IDS_MAX_SIZE // 2]

                if msg.msg_id in self.recent_msg_ids:
                    self.recent_msg_ids.remove(msg.msg_id)
                    raise SecurityCheckMismatch(
                        "The msg_id is belong to most recent closed connection."
                    )

                if self.stored_msg_ids:
                    if msg.msg_id < self.stored_msg_ids[0]:
                        raise SecurityCheckMismatch(
                            "The msg_id is lower than all the stored values"
                        )

                    if msg.msg_id in self.stored_msg_ids:
                        raise SecurityCheckMismatch(
                            "The msg_id is equal to any of the stored values"
                        )

                    # Lock-free, non-mutating server time check (does NOT advance
                    # MsgFactory._last_msg_id on every incoming chunk).
                    reference_msg_id = int(self.client.server_time * (2**32))
                    time_diff = (msg.msg_id - reference_msg_id) / 2**32

                    if time_diff > 30:
                        raise SecurityCheckMismatch(
                            "The msg_id belongs to over 30 seconds in the future."
                        )

                    if time_diff < -300:
                        raise SecurityCheckMismatch(
                            "The msg_id belongs to over 300 seconds in the past."
                        )

                    self.ignore_count = 0
            except SecurityCheckMismatch as exc:
                log.debug("Discarding packet: %s", exc)
                self.ignore_count += 1
                if self.ignore_count >= self.MAX_CONSECUTIVE_IGNORED:
                    self._trigger_failure_recovery(ConnectionResetError(str(exc)))
                continue
            else:
                bisect.insort(self.stored_msg_ids, msg.msg_id)

            if isinstance(msg.body, (raw.types.MsgDetailedInfo, raw.types.MsgNewDetailedInfo)):
                self.pending_acks.add(msg.body.answer_msg_id)
                continue

            if isinstance(msg.body, raw.types.NewSessionCreated):
                continue

            msg_id: int | None = None
            if isinstance(msg.body, raw.types.BadServerSalt):
                msg_id = msg.body.bad_msg_id
                self.salt = msg.body.new_server_salt
            elif isinstance(msg.body, raw.types.BadMsgNotification):
                msg_id = msg.body.bad_msg_id
            elif isinstance(msg.body, (FutureSalts, raw.types.RpcResult)):
                msg_id = msg.body.req_msg_id
            elif isinstance(msg.body, raw.types.Pong):
                msg_id = msg.body.msg_id
            else:
                if self.client is not None and not getattr(self.client, "no_updates", False):
                    self._create_tracked_task(self.client.handle_updates(msg.body))

            if msg_id is not None and msg_id in self.results:
                self.results[msg_id].value = getattr(msg.body, "result", msg.body)
                self.results[msg_id].event.set()

        # Atomic swap BEFORE await send() so concurrent handle_packet tasks neither
        # duplicate MsgsAck nor wipe newly added server msg_ids.
        if len(self.pending_acks) >= self.ACKS_THRESHOLD:
            to_ack = list(self.pending_acks)
            self.pending_acks.clear()
            try:
                await self.send(raw.types.MsgsAck(msg_ids=to_ack), wait_response=False)
            except OSError:
                self.pending_acks.update(to_ack)

    async def ping_worker(self) -> None:
        """Non-disruptive keepalive ping loop (no 5 s GetFutureSalts stall)."""
        while True:
            try:
                await asyncio.wait_for(self.ping_task_event.wait(), self.PING_INTERVAL)
            except TimeoutError:
                pass
            else:
                break

            try:
                await self.send(
                    raw.functions.PingDelayDisconnect(
                        ping_id=await self.msg_factory.allocate_message_identity(),
                        disconnect_delay=max(60, int(self.WAIT_TIMEOUT) + 45),
                    ),
                    wait_response=False,
                )
            except OSError as exc:
                log.debug("DownloadSession ping failed: %s %s", type(exc).__name__, exc)
                self._trigger_failure_recovery(
                    exc if isinstance(exc, ConnectionResetError) else ConnectionResetError(str(exc))
                )
                break
            except RPCError:
                pass

    async def recv_worker(self) -> None:
        while True:
            conn = self.connection
            if conn is None:
                break
            packet = await conn.recv()

            if packet is None or len(packet) == 4:
                transport_exc: Exception = ConnectionResetError("Connection closed by peer")
                if packet:
                    error_code = -Int.read(BytesIO(packet))
                    if error_code == 404:
                        transport_exc = AuthKeyNotFound(
                            "Auth key not found in the system. Re-authorize your session."
                        )
                        self._trigger_failure_recovery(transport_exc)
                        break
                    if error_code == 429:
                        transport_exc = TransportFlood(
                            "Transport flood (-429). Please slow down requests."
                        )
                    elif error_code == 444:
                        transport_exc = InvalidDC("Invalid data center (-444).")
                    else:
                        transport_exc = TransportError(f"Server sent transport error -{error_code}")

                if self.is_started.is_set():
                    self._trigger_failure_recovery(transport_exc)
                break

            self._create_tracked_task(self.handle_packet(packet))
