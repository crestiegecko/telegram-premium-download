"""Crash-safe resumable checkpoints and bounded-memory async POSIX pwrite writer.

Provides:
  - ``FileFingerprint``: immutable media identity (``dc_id``, ``media_id``,
    ``access_hash``, ``thumb_size``, ``file_size``, ``chunk_size``) explicitly
    excluding Telegram's rotating ``file_reference``.
  - ``ChunkRangeSet``: sorted, coalesced half-open ``[start, end)`` intervals for
    compact O(log k) resume tracking.
  - ``ResumeStateStore``: atomic ``.tgdl.state.json`` sidecar persistence with
    chunk-0 SHA-256 verification on restart.
  - ``AsyncPwriteWriter``: dedicated 2-worker ``ThreadPoolExecutor`` for
    ``os.pwrite``, bounded write-buffer backpressure (32 MiB default), strict
    post-pwrite durability callbacks, and single ``os.fsync`` on ``finalize()``.
"""

from __future__ import annotations

import asyncio
import bisect
import hashlib
import json
import logging
import os
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

STATE_SCHEMA_VERSION = 1
DEFAULT_MAX_BUFFERED_BYTES = 32 * 1024 * 1024  # 32 MiB write-queue RAM cap
DEFAULT_IO_WORKERS = 2

_FALLBACK_IO_LOCK = threading.Lock()
_O_BINARY = getattr(os, "O_BINARY", 0)


def pwrite_all(fd: int, data: bytes, offset: int) -> None:
    """Write ``data`` completely at ``offset`` using zero-copy ``memoryview`` + ``os.pwrite``.

    Falls back to a thread-safe ``os.lseek`` + ``os.write`` sequence on platforms
    without POSIX ``os.pwrite`` (e.g. Windows).
    """
    view = memoryview(data)
    written = 0
    total = len(view)
    if hasattr(os, "pwrite"):
        while written < total:
            n = os.pwrite(fd, view[written:], offset + written)
            if n <= 0:
                raise OSError(f"os.pwrite returned {n} bytes at offset {offset + written}")
            written += n
        return

    with _FALLBACK_IO_LOCK:
        os.lseek(fd, offset, os.SEEK_SET)
        while written < total:
            n = os.write(fd, view[written:])
            if n <= 0:
                raise OSError(f"os.write returned {n} bytes at offset {offset + written}")
            written += n


def pread_exact(fd: int, offset: int, length: int) -> bytes:
    """Read up to ``length`` bytes starting at ``offset`` using POSIX ``os.pread``."""
    chunks: list[bytes] = []
    remaining = length
    pos = offset
    if hasattr(os, "pread"):
        while remaining > 0:
            data = os.pread(fd, remaining, pos)
            if not data:
                break
            chunks.append(data)
            pos += len(data)
            remaining -= len(data)
        return b"".join(chunks) if len(chunks) != 1 else chunks[0]

    with _FALLBACK_IO_LOCK:
        os.lseek(fd, offset, os.SEEK_SET)
        while remaining > 0:
            data = os.read(fd, remaining)
            if not data:
                break
            chunks.append(data)
            remaining -= len(data)
    return b"".join(chunks) if len(chunks) != 1 else chunks[0]


@dataclass(frozen=True, slots=True)
class FileFingerprint:
    """Immutable media identity excluding Telegram's rotating ``file_reference``."""

    location_kind: str
    media_id: int
    access_hash: int
    thumb_size: str
    dc_id: int
    file_size: int
    chunk_size: int

    @classmethod
    def from_location(
        cls,
        location: Any,
        *,
        dc_id: int,
        file_size: int,
        chunk_size: int,
    ) -> FileFingerprint:
        qual = type(location).__name__
        if "Document" in qual:
            kind = "document"
            media_id = int(getattr(location, "id", 0))
            access_hash = int(getattr(location, "access_hash", 0))
            thumb_size = str(getattr(location, "thumb_size", "") or "")
        elif "PeerPhoto" in qual:
            kind = "chat_photo"
            media_id = int(getattr(location, "photo_id", 0))
            peer = getattr(location, "peer", None)
            access_hash = int(getattr(peer, "access_hash", 0) or getattr(peer, "chat_id", 0) or 0)
            thumb_size = "big" if getattr(location, "big", False) else "small"
        elif "Photo" in qual:
            kind = "photo"
            media_id = int(getattr(location, "id", 0))
            access_hash = int(getattr(location, "access_hash", 0))
            thumb_size = str(getattr(location, "thumb_size", "") or "")
        else:
            kind = qual.lower()
            media_id = int(getattr(location, "id", 0) or getattr(location, "volume_id", 0) or 0)
            access_hash = int(
                getattr(location, "access_hash", 0) or getattr(location, "secret", 0) or 0
            )
            thumb_size = str(getattr(location, "thumb_size", "") or "")

        return cls(
            location_kind=kind,
            media_id=media_id,
            access_hash=access_hash,
            thumb_size=thumb_size,
            dc_id=int(dc_id),
            file_size=int(file_size),
            chunk_size=int(chunk_size),
        )

    def matches(self, other: FileFingerprint) -> bool:
        """Return True if both fingerprints refer to the same immutable file & chunking.

        Tolerates ``dc_id`` shifts caused by ``FileMigrate``.
        """
        return (
            self.location_kind == other.location_kind
            and self.media_id == other.media_id
            and self.access_hash == other.access_hash
            and self.thumb_size == other.thumb_size
            and self.file_size == other.file_size
            and self.chunk_size == other.chunk_size
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "location_kind": self.location_kind,
            "media_id": self.media_id,
            "access_hash": self.access_hash,
            "thumb_size": self.thumb_size,
            "dc_id": self.dc_id,
            "file_size": self.file_size,
            "chunk_size": self.chunk_size,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FileFingerprint:
        return cls(
            location_kind=str(data["location_kind"]),
            media_id=int(data["media_id"]),
            access_hash=int(data["access_hash"]),
            thumb_size=str(data.get("thumb_size", "")),
            dc_id=int(data["dc_id"]),
            file_size=int(data["file_size"]),
            chunk_size=int(data["chunk_size"]),
        )


class ChunkRangeSet:
    """Sorted, coalesced half-open integer intervals ``[start, end)``."""

    def __init__(self, ranges: Sequence[Sequence[int]] = ()) -> None:
        self._starts: list[int] = []
        self._ends: list[int] = []
        self._count = 0
        for item in ranges:
            if len(item) != 2:
                continue
            start, end = int(item[0]), int(item[1])
            if start < 0 or end <= start:
                continue
            self._insert_range(start, end)

    def _insert_range(self, start: int, end: int) -> int:
        idx = bisect.bisect_left(self._starts, start)
        if idx > 0 and self._ends[idx - 1] >= start:
            idx -= 1

        new_start = start
        new_end = end
        merge_end = idx
        covered_existing = 0

        while merge_end < len(self._starts) and self._starts[merge_end] <= new_end:
            s_i = self._starts[merge_end]
            e_i = self._ends[merge_end]
            new_start = min(new_start, s_i)
            new_end = max(new_end, e_i)
            covered_existing += e_i - s_i
            merge_end += 1

        self._starts[idx:merge_end] = [new_start]
        self._ends[idx:merge_end] = [new_end]
        added = (new_end - new_start) - covered_existing
        self._count += added
        return added

    def add(self, part_idx: int) -> bool:
        """Add ``part_idx`` to the set. Returns ``True`` if it was not already present."""
        if part_idx < 0:
            raise ValueError(f"part_idx must be non-negative, got {part_idx}")
        return self._insert_range(part_idx, part_idx + 1) > 0

    def contains(self, part_idx: int) -> bool:
        idx = bisect.bisect_right(self._starts, part_idx) - 1
        return idx >= 0 and self._starts[idx] <= part_idx < self._ends[idx]

    def missing_parts(self, total_parts: int) -> list[int]:
        missing: list[int] = []
        cursor = 0
        for start, end in zip(self._starts, self._ends, strict=True):
            if start >= total_parts:
                break
            if cursor < start:
                missing.extend(range(cursor, start))
            cursor = max(cursor, min(end, total_parts))
        if cursor < total_parts:
            missing.extend(range(cursor, total_parts))
        return missing

    def to_list(self) -> list[list[int]]:
        return [[s, e] for s, e in zip(self._starts, self._ends, strict=True)]

    def completed_bytes(self, file_size: int, chunk_size: int) -> int:
        """Compute exact durable bytes covered by this range set."""
        if file_size <= 0 or chunk_size <= 0 or not self._starts:
            return 0
        total = 0
        for start, end in zip(self._starts, self._ends, strict=True):
            byte_start = start * chunk_size
            if byte_start >= file_size:
                break
            byte_end = min(end * chunk_size, file_size)
            if byte_end > byte_start:
                total += byte_end - byte_start
        return total

    @property
    def completed_count(self) -> int:
        return self._count

    def __len__(self) -> int:
        return self._count

    def __contains__(self, part_idx: object) -> bool:
        if not isinstance(part_idx, int):
            return False
        return self.contains(part_idx)


def state_path_for(dest_path: Path) -> Path:
    """Return the sidecar ``.tgdl.state.json`` path for ``dest_path``."""
    return dest_path.with_name(f".{dest_path.name}.tgdl.state.json")


def part_path_for(dest_path: Path) -> Path:
    """Return the partial ``.tgdl.part`` path for ``dest_path``."""
    return dest_path.with_name(f".{dest_path.name}.tgdl.part")


class ResumeStateStore:
    """Atomic JSON sidecar checkpoint store for ``.tgdl.state.json``."""

    def __init__(
        self,
        dest_path: Path,
        fingerprint: FileFingerprint,
        total_parts: int,
        *,
        enabled: bool = True,
        flush_every_chunks: int = 16,
        flush_interval_s: float = 2.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.dest_path = dest_path
        self.state_path = state_path_for(dest_path)
        self.temp_state_path = dest_path.with_name(f".{dest_path.name}.tgdl.state.json.tmp")
        self.fingerprint = fingerprint
        self.total_parts = total_parts
        self.enabled = enabled and fingerprint.file_size > 0 and total_parts > 0
        self._flush_every_chunks = max(1, flush_every_chunks)
        self._flush_interval_s = max(0.1, flush_interval_s)
        self._clock = clock

        self._ranges = ChunkRangeSet()
        self._completed_bytes = 0
        self._head_chunk_sha256: str | None = None
        self._dirty_chunks = 0
        self._last_flush_at = clock()
        self._flush_lock = asyncio.Lock()

    @property
    def ranges(self) -> ChunkRangeSet:
        return self._ranges

    @property
    def completed_bytes(self) -> int:
        return self._completed_bytes

    @property
    def head_chunk_sha256(self) -> str | None:
        return self._head_chunk_sha256

    def update_dc_id(self, dc_id: int) -> None:
        if dc_id == self.fingerprint.dc_id:
            return
        self.fingerprint = FileFingerprint(
            location_kind=self.fingerprint.location_kind,
            media_id=self.fingerprint.media_id,
            access_hash=self.fingerprint.access_hash,
            thumb_size=self.fingerprint.thumb_size,
            dc_id=int(dc_id),
            file_size=self.fingerprint.file_size,
            chunk_size=self.fingerprint.chunk_size,
        )

    def load_if_valid(self, part_path: Path) -> tuple[ChunkRangeSet, int]:
        """Validate ``.tgdl.state.json`` + ``.tgdl.part`` + chunk-0 SHA-256.

        Returns ``(completed_ranges, resumed_bytes)``. If any check fails, removes
        the stale state file and returns an empty ``ChunkRangeSet`` with ``0``.
        """
        if not self.enabled:
            return ChunkRangeSet(), 0
        if not self.state_path.exists() or not part_path.exists():
            return ChunkRangeSet(), 0

        try:
            raw_text = self.state_path.read_text(encoding="utf-8")
            payload = json.loads(raw_text)
            if not isinstance(payload, dict):
                raise ValueError("State payload is not a JSON object")
            if int(payload.get("version", -1)) != STATE_SCHEMA_VERSION:
                raise ValueError("Unsupported state schema version")

            stored_fp = FileFingerprint.from_dict(payload["fingerprint"])
            if not self.fingerprint.matches(stored_fp):
                raise ValueError("File fingerprint mismatch")

            if int(payload.get("total_parts", -1)) != self.total_parts:
                raise ValueError("total_parts mismatch")

            part_stat = part_path.stat()
            if part_stat.st_size != self.fingerprint.file_size:
                raise ValueError(
                    f".part size {part_stat.st_size} != expected {self.fingerprint.file_size}"
                )

            ranges = ChunkRangeSet(payload.get("completed_ranges", []))
            head_sha = payload.get("head_chunk_sha256")
            if ranges.contains(0) and head_sha:
                head_len = min(self.fingerprint.chunk_size, self.fingerprint.file_size)
                with part_path.open("rb") as fh:
                    head_bytes = fh.read(head_len)
                if len(head_bytes) != head_len:
                    raise ValueError("Truncated chunk 0 in .part file")
                actual_sha = hashlib.sha256(head_bytes).hexdigest()
                if actual_sha != str(head_sha):
                    raise ValueError("Chunk-0 SHA-256 mismatch")

            resumed_bytes = ranges.completed_bytes(
                self.fingerprint.file_size,
                self.fingerprint.chunk_size,
            )
            self._ranges = ranges
            self._completed_bytes = resumed_bytes
            self._head_chunk_sha256 = str(head_sha) if head_sha else None
            self._dirty_chunks = 0
            return ranges, resumed_bytes
        except Exception as exc:
            log.debug("Ignoring stale resume checkpoint %s: %s", self.state_path, exc)
            self._unlink_sync()
            self._ranges = ChunkRangeSet()
            self._completed_bytes = 0
            self._head_chunk_sha256 = None
            return ChunkRangeSet(), 0

    def mark_durable(
        self,
        part_idx: int,
        byte_len: int,
        head_sha256: str | None = None,
    ) -> bool:
        """Record a chunk strictly AFTER ``os.pwrite`` succeeded.

        Returns ``True`` when a sidecar flush is due.
        """
        if not self.enabled:
            return False
        added = self._ranges.add(part_idx)
        if added:
            self._completed_bytes += max(0, byte_len)
            self._dirty_chunks += 1
        if part_idx == 0 and head_sha256:
            self._head_chunk_sha256 = head_sha256

        now = self._clock()
        return self._dirty_chunks >= self._flush_every_chunks or (
            self._dirty_chunks > 0 and (now - self._last_flush_at) >= self._flush_interval_s
        )

    def _serialize_payload(self) -> str:
        payload = {
            "version": STATE_SCHEMA_VERSION,
            "fingerprint": self.fingerprint.to_dict(),
            "total_parts": self.total_parts,
            "completed_ranges": self._ranges.to_list(),
            "completed_bytes": self._ranges.completed_bytes(
                self.fingerprint.file_size,
                self.fingerprint.chunk_size,
            ),
            "head_chunk_sha256": self._head_chunk_sha256,
            "updated_at": time.time(),
        }
        return json.dumps(payload, separators=(",", ":"))

    def _write_atomic_sync(self, content: str) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        with self.temp_state_path.open("w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(self.temp_state_path, self.state_path)

    async def flush(self) -> None:
        """Atomically persist ``.tgdl.state.json`` via temp file + ``os.replace``."""
        if not self.enabled:
            return
        async with self._flush_lock:
            if self._ranges.completed_count == 0 and not self.state_path.exists():
                return
            content = self._serialize_payload()
            await asyncio.to_thread(self._write_atomic_sync, content)
            self._dirty_chunks = 0
            self._last_flush_at = self._clock()

    def _unlink_sync(self) -> None:
        for path in (self.temp_state_path, self.state_path):
            try:
                if path.exists():
                    path.unlink()
            except OSError:
                pass

    async def cleanup(self) -> None:
        """Delete ``.tgdl.state.json`` and any leftover ``.tgdl.state.json.tmp``."""
        await asyncio.to_thread(self._unlink_sync)


class AsyncPwriteWriter:
    """Bounded-memory, dedicated 2-worker ``ThreadPoolExecutor`` POSIX ``os.pwrite`` writer."""

    def __init__(
        self,
        dest_path: Path,
        total_size: int = 0,
        *,
        overwrite: bool = True,
        max_buffered_bytes: int = DEFAULT_MAX_BUFFERED_BYTES,
        io_workers: int = DEFAULT_IO_WORKERS,
    ) -> None:
        self.dest_path = dest_path
        self.total_size = total_size
        self.overwrite = overwrite
        self.temp_path = part_path_for(dest_path)
        self._max_buffered_bytes = max(1, int(max_buffered_bytes))
        self._io_workers = max(1, int(io_workers))

        self._fd: int | None = None
        self._closed = False
        self._executor: ThreadPoolExecutor | None = None
        self._buffered_bytes = 0
        self._peak_buffered_bytes = 0
        self._buf_cond = asyncio.Condition()
        self._pending_tasks: set[asyncio.Task[None]] = set()
        self._first_error: BaseException | None = None

    @property
    def buffered_bytes(self) -> int:
        return self._buffered_bytes

    @property
    def peak_buffered_bytes(self) -> int:
        return self._peak_buffered_bytes

    def open(self, *, resume_existing: bool = False) -> bool:
        """Open ``.tgdl.part``. Returns ``True`` if an existing partial file was resumed."""
        self.dest_path.parent.mkdir(parents=True, exist_ok=True)
        if self.dest_path.exists() and not self.overwrite:
            raise FileExistsError(f"Destination file already exists: {self.dest_path}")

        resumed = False
        if resume_existing and self.temp_path.exists():
            fd = os.open(self.temp_path, os.O_RDWR | _O_BINARY, 0o644)
            resumed = True
        else:
            flags = os.O_CREAT | os.O_RDWR | os.O_TRUNC | _O_BINARY
            fd = os.open(self.temp_path, flags, 0o644)
            try:
                if self.total_size > 0:
                    os.ftruncate(fd, self.total_size)
            except Exception:
                os.close(fd)
                self._unlink_temp()
                raise

        self._fd = fd
        self._closed = False
        self._first_error = None
        self._executor = ThreadPoolExecutor(
            max_workers=self._io_workers,
            thread_name_prefix="tgdl-pwrite",
        )
        return resumed

    def _check_error(self) -> None:
        if self._first_error is not None:
            raise self._first_error

    async def enqueue_write(
        self,
        part_idx: int,
        offset: int,
        data: bytes,
        *,
        on_written: Callable[[int, int, str | None], None] | None = None,
    ) -> None:
        """Queue an out-of-order ``os.pwrite`` under the bounded byte-budget cap.

        ``on_written(part_idx, byte_len, head_sha256)`` is invoked strictly AFTER
        ``os.pwrite`` returns successfully.
        """
        self._check_error()
        if self._fd is None or self._executor is None:
            raise RuntimeError("AsyncPwriteWriter is not open.")
        if not data:
            return

        size = len(data)
        async with self._buf_cond:
            while self._buffered_bytes > 0 and (
                self._buffered_bytes + size > self._max_buffered_bytes
            ):
                self._check_error()
                await self._buf_cond.wait()
            self._check_error()
            self._buffered_bytes += size
            self._peak_buffered_bytes = max(self._peak_buffered_bytes, self._buffered_bytes)

        fd = self._fd
        executor = self._executor
        loop = asyncio.get_running_loop()

        def _do_pwrite() -> str | None:
            pwrite_all(fd, data, offset)
            if part_idx == 0:
                return hashlib.sha256(data).hexdigest()
            return None

        async def _task_body() -> None:
            try:
                head_sha = await loop.run_in_executor(executor, _do_pwrite)
                if on_written is not None:
                    on_written(part_idx, size, head_sha)
            except BaseException as exc:
                if self._first_error is None:
                    self._first_error = exc
                raise
            finally:
                async with self._buf_cond:
                    self._buffered_bytes = max(0, self._buffered_bytes - size)
                    self._buf_cond.notify_all()

        task = asyncio.create_task(_task_body())
        self._pending_tasks.add(task)
        task.add_done_callback(self._pending_tasks.discard)

    async def write_at(self, offset: int, data: bytes) -> None:
        """Direct awaitable write at ``offset`` on the dedicated I/O executor."""
        self._check_error()
        if self._fd is None or self._executor is None:
            raise RuntimeError("AsyncPwriteWriter is not open.")
        if not data:
            return
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(self._executor, pwrite_all, self._fd, data, offset)

    async def read_at(self, offset: int, length: int) -> bytes:
        """Drain queued writes, then read ``length`` bytes at ``offset``."""
        await self.drain()
        if self._fd is None or self._executor is None:
            raise RuntimeError("AsyncPwriteWriter is not open.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, pread_exact, self._fd, offset, length)

    async def drain(self) -> None:
        """Wait for all queued writes to complete; re-raise any disk I/O error."""
        while self._pending_tasks:
            batch = list(self._pending_tasks)
            results = await asyncio.gather(*batch, return_exceptions=True)
            for res in results:
                if isinstance(res, BaseException) and self._first_error is None:
                    self._first_error = res
        self._check_error()

    def _shutdown_executor(self) -> None:
        executor = self._executor
        self._executor = None
        if executor is not None:
            executor.shutdown(wait=False)

    async def finalize(
        self,
        actual_size: int | None = None,
        *,
        fsync: bool = True,
    ) -> Path:
        """Drain -> optional ``ftruncate`` -> single ``os.fsync`` -> close -> ``os.replace``."""
        await self.drain()
        if self._fd is None:
            raise RuntimeError("AsyncPwriteWriter is not open.")

        fd = self._fd
        self._fd = None
        self._closed = True
        executor = self._executor

        def _finish() -> None:
            try:
                if actual_size is not None and actual_size != self.total_size:
                    os.ftruncate(fd, actual_size)
                if fsync:
                    os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(self.temp_path, self.dest_path)

        try:
            if executor is not None:
                await asyncio.get_running_loop().run_in_executor(executor, _finish)
            else:
                await asyncio.to_thread(_finish)
        finally:
            self._shutdown_executor()

        return self.dest_path

    async def suspend(self, *, drain_timeout: float = 2.0) -> None:
        """Flush queued writes and close fd while preserving ``.tgdl.part`` for resume."""
        if self._pending_tasks:
            batch = list(self._pending_tasks)
            try:
                await asyncio.wait_for(
                    asyncio.gather(*batch, return_exceptions=True),
                    timeout=drain_timeout,
                )
            except TimeoutError:
                pass

        fd = self._fd
        self._fd = None
        self._closed = True
        executor = self._executor
        self._executor = None

        def _close_only() -> None:
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            if executor is not None:
                executor.shutdown(wait=True)

        await asyncio.to_thread(_close_only)

    async def abort(self) -> None:
        """Wait for active I/O to settle, close fd, and unlink ``.tgdl.part``."""
        if self._pending_tasks:
            batch = list(self._pending_tasks)
            await asyncio.gather(*batch, return_exceptions=True)

        fd = self._fd
        self._fd = None
        self._closed = True
        executor = self._executor
        self._executor = None

        def _cleanup() -> None:
            if executor is not None:
                executor.shutdown(wait=True)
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
