"""Production SQLite-backed concurrent batch downloader for thousands of Telegram files.

Designed for 3,000–4,000+ file jobs:
  - SQLite WAL state queue (`BatchQueueStore`) for crash-safe resume, idempotent
    enqueuing, `--retry-failed`, and clean `Ctrl+C` checkpointing.
  - Concurrent multi-file scheduler (`BatchDownloader`) running 4–8+ files in
    parallel over one warm backend & shared per-DC socket pool (which also
    bypasses TDLib's per-file 3 ms `DelayDispatcher` cap on <1 GiB files).
  - Automatic per-item message resolution on download so `file_reference`s stay
    fresh across multi-hour runs, collision-safe naming (`--dedupe-names`),
    size-verified `--skip-existing`, and live aggregate throughput telemetry.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import ntpath
import re
import sqlite3
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .backends import is_fallback_eligible_error
from .models import DownloadResult, MediaItem, ProgressEvent
from .protocol import DownloaderBackend, parse_target

log = logging.getLogger(__name__)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS batch_runs (
    run_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    backend TEXT NOT NULL,
    output_dir TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_items (
    item_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    target_raw TEXT NOT NULL,
    message_id INTEGER NOT NULL DEFAULT 0,
    file_name TEXT NOT NULL DEFAULT '',
    file_size INTEGER NOT NULL DEFAULT 0,
    media_type TEXT NOT NULL DEFAULT '',
    source_label TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending',
    output_path TEXT NOT NULL DEFAULT '',
    bytes_downloaded INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    elapsed_seconds REAL NOT NULL DEFAULT 0.0,
    updated_at REAL NOT NULL,
    UNIQUE(run_id, target_raw)
);

CREATE INDEX IF NOT EXISTS idx_batch_items_run_status
    ON batch_items(run_id, status, item_id);
"""


@dataclass(slots=True)
class BatchItemRecord:
    """One queued item persisted in SQLite."""

    item_id: int
    run_id: str
    target_raw: str
    message_id: int = 0
    file_name: str = ""
    file_size: int = 0
    media_type: str = ""
    status: str = "pending"
    output_path: str = ""
    bytes_downloaded: int = 0
    attempts: int = 0
    last_error: str = ""
    elapsed_seconds: float = 0.0
    source_label: str = ""


@dataclass(slots=True)
class BatchStats:
    """Aggregate counts for a batch run from SQLite."""

    total: int = 0
    pending: int = 0
    running: int = 0
    completed: int = 0
    skipped: int = 0
    failed: int = 0
    bytes_completed: int = 0
    total_known_bytes: int = 0

    @property
    def done(self) -> int:
        return self.completed + self.skipped


@dataclass(slots=True)
class BatchProgressSnapshot:
    """Real-time aggregate + active-file telemetry for Rich live dashboard."""

    run_id: str
    total_files: int
    completed_files: int
    skipped_files: int
    failed_files: int
    in_flight_files: int
    session_downloaded_bytes: int
    total_known_bytes: int
    elapsed_seconds: float
    instant_bps: float
    average_bps: float
    peak_bps: float
    active_items: dict[str, ProgressEvent] = field(default_factory=dict)
    interrupted: bool = False


BatchProgressCallback = Callable[[BatchProgressSnapshot], None]


@dataclass(slots=True)
class BatchRunReport:
    """Final report returned after a concurrent batch run finishes or pauses."""

    run_id: str
    backend: str
    state_db: Path
    output_dir: Path
    elapsed_seconds: float
    session_bytes: int
    average_bps: float
    peak_bps: float
    stats: BatchStats
    results: list[DownloadResult] = field(default_factory=list)
    errors: dict[str, str] = field(default_factory=dict)
    interrupted: bool = False

    @property
    def average_mbs_decimal(self) -> float:
        return self.average_bps / 1_000_000

    @property
    def average_mbps(self) -> float:
        return self.average_bps / (1024 * 1024)

    @property
    def peak_mbps(self) -> float:
        return self.peak_bps / (1024 * 1024)


class BatchQueueStore:
    """Crash-safe SQLite WAL persistent queue for thousands of batch download items."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=30.0,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._conn.executescript(_SCHEMA_SQL)
        self._migrate_schema()
        self._conn.commit()

    def _migrate_schema(self) -> None:
        """Apply backward-compatible SQLite schema migrations for older batch DBs."""
        cols = {
            str(row["name"])
            for row in self._conn.execute("PRAGMA table_info(batch_items)").fetchall()
        }
        if "source_label" not in cols:
            self._conn.execute(
                "ALTER TABLE batch_items ADD COLUMN source_label TEXT NOT NULL DEFAULT ''"
            )

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> BatchQueueStore:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def ensure_run(
        self,
        run_id: str,
        *,
        source: str,
        backend: str,
        output_dir: Path,
    ) -> None:
        now = time.time()
        self._conn.execute(
            """
            INSERT INTO batch_runs (run_id, source, backend, output_dir, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
                backend = excluded.backend,
                output_dir = excluded.output_dir,
                updated_at = excluded.updated_at
            """,
            (run_id, source, backend, str(output_dir), now, now),
        )
        self._conn.commit()

    def enqueue_media_items(self, run_id: str, items: Sequence[MediaItem]) -> int:
        """Bulk-insert discovered MediaItems idempotently; returns count newly added."""
        if not items:
            return 0
        now = time.time()
        before = self._count_items(run_id)
        rows = [
            (
                run_id,
                it.link_hint or f"{it.chat_id}:{it.message_id}",
                int(it.message_id),
                it.file_name,
                int(it.file_size),
                it.media_type,
                it.source_label or "",
                now,
            )
            for it in items
        ]
        self._conn.executemany(
            """
            INSERT OR IGNORE INTO batch_items (
                run_id, target_raw, message_id, file_name, file_size,
                media_type, source_label, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        self._conn.commit()
        return self._count_items(run_id) - before

    def enqueue_targets(
        self,
        run_id: str,
        targets: Sequence[str],
        *,
        source_label: str = "",
    ) -> int:
        """Bulk-insert raw target strings idempotently; returns count newly added."""
        if not targets:
            return 0
        now = time.time()
        before = self._count_items(run_id)
        rows = []
        for raw in targets:
            cleaned = raw.strip()
            if not cleaned:
                continue
            parsed = parse_target(cleaned)
            rows.append((run_id, parsed.raw, parsed.message_id, "", 0, "", source_label, now))
        self._conn.executemany(
            """
            INSERT OR IGNORE INTO batch_items (
                run_id, target_raw, message_id, file_name, file_size,
                media_type, source_label, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        self._conn.commit()
        return self._count_items(run_id) - before

    def _count_items(self, run_id: str) -> int:
        row = self._conn.execute(
            "SELECT COUNT(*) AS c FROM batch_items WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        return int(row["c"]) if row else 0

    def reset_interrupted_running(self, run_id: str) -> int:
        """Reset any items stuck in 'running' from an interrupted run back to 'pending'."""
        cur = self._conn.execute(
            """
            UPDATE batch_items
            SET status = 'pending', updated_at = ?
            WHERE run_id = ? AND status = 'running'
            """,
            (time.time(), run_id),
        )
        self._conn.commit()
        return int(cur.rowcount)

    def requeue_failed(self, run_id: str) -> int:
        """Reset all 'failed' items in this run back to 'pending'."""
        cur = self._conn.execute(
            """
            UPDATE batch_items
            SET status = 'pending', last_error = '', updated_at = ?
            WHERE run_id = ? AND status = 'failed'
            """,
            (time.time(), run_id),
        )
        self._conn.commit()
        return int(cur.rowcount)

    def list_pending(self, run_id: str) -> list[BatchItemRecord]:
        rows = self._conn.execute(
            """
            SELECT item_id, run_id, target_raw, message_id, file_name, file_size,
                   media_type, source_label, status, output_path, bytes_downloaded,
                   attempts, last_error, elapsed_seconds
            FROM batch_items
            WHERE run_id = ? AND status = 'pending'
            ORDER BY item_id ASC
            """,
            (run_id,),
        ).fetchall()
        return [
            BatchItemRecord(
                item_id=int(r["item_id"]),
                run_id=str(r["run_id"]),
                target_raw=str(r["target_raw"]),
                message_id=int(r["message_id"]),
                file_name=str(r["file_name"]),
                file_size=int(r["file_size"]),
                media_type=str(r["media_type"]),
                status=str(r["status"]),
                output_path=str(r["output_path"]),
                bytes_downloaded=int(r["bytes_downloaded"]),
                attempts=int(r["attempts"]),
                last_error=str(r["last_error"]),
                elapsed_seconds=float(r["elapsed_seconds"]),
                source_label=str(r["source_label"]),
            )
            for r in rows
        ]

    def mark_running(self, item_id: int) -> None:
        self._conn.execute(
            """
            UPDATE batch_items
            SET status = 'running', attempts = attempts + 1, updated_at = ?
            WHERE item_id = ?
            """,
            (time.time(), item_id),
        )
        self._conn.commit()

    def mark_completed(
        self,
        item_id: int,
        *,
        output_path: Path,
        file_name: str,
        bytes_downloaded: int,
        elapsed_seconds: float,
    ) -> None:
        self._conn.execute(
            """
            UPDATE batch_items
            SET status = 'completed',
                output_path = ?,
                file_name = CASE WHEN ? != '' THEN ? ELSE file_name END,
                file_size = CASE WHEN file_size = 0 THEN ? ELSE file_size END,
                bytes_downloaded = ?,
                elapsed_seconds = ?,
                last_error = '',
                updated_at = ?
            WHERE item_id = ?
            """,
            (
                str(output_path),
                file_name,
                file_name,
                int(bytes_downloaded),
                int(bytes_downloaded),
                float(elapsed_seconds),
                time.time(),
                item_id,
            ),
        )
        self._conn.commit()

    def mark_skipped(self, item_id: int, *, output_path: Path, bytes_on_disk: int) -> None:
        self._conn.execute(
            """
            UPDATE batch_items
            SET status = 'skipped',
                output_path = ?,
                bytes_downloaded = ?,
                last_error = '',
                updated_at = ?
            WHERE item_id = ?
            """,
            (str(output_path), int(bytes_on_disk), time.time(), item_id),
        )
        self._conn.commit()

    def mark_failed(self, item_id: int, error: str) -> None:
        self._conn.execute(
            """
            UPDATE batch_items
            SET status = 'failed',
                last_error = ?,
                updated_at = ?
            WHERE item_id = ?
            """,
            (error[:1000], time.time(), item_id),
        )
        self._conn.commit()

    def mark_pending(self, item_id: int) -> None:
        self._conn.execute(
            """
            UPDATE batch_items
            SET status = 'pending', updated_at = ?
            WHERE item_id = ?
            """,
            (time.time(), item_id),
        )
        self._conn.commit()

    def stats(self, run_id: str) -> BatchStats:
        rows = self._conn.execute(
            """
            SELECT status, COUNT(*) AS c,
                   COALESCE(SUM(bytes_downloaded), 0) AS dl_bytes,
                   COALESCE(SUM(file_size), 0) AS known_bytes
            FROM batch_items
            WHERE run_id = ?
            GROUP BY status
            """,
            (run_id,),
        ).fetchall()
        st = BatchStats()
        for r in rows:
            status = str(r["status"])
            cnt = int(r["c"])
            st.total += cnt
            st.total_known_bytes += int(r["known_bytes"])
            if status == "pending":
                st.pending = cnt
            elif status == "running":
                st.running = cnt
            elif status == "completed":
                st.completed = cnt
                st.bytes_completed += int(r["dl_bytes"])
            elif status == "skipped":
                st.skipped = cnt
            elif status == "failed":
                st.failed = cnt
        return st

    def filename_counts(self, run_id: str) -> dict[str, int]:
        rows = self._conn.execute(
            """
            SELECT file_name, COUNT(*) AS c
            FROM batch_items
            WHERE run_id = ? AND file_name != ''
            GROUP BY file_name
            """,
            (run_id,),
        ).fetchall()
        return {str(r["file_name"]): int(r["c"]) for r in rows}

    def filename_counts_by_source(self, run_id: str) -> dict[tuple[str, str], int]:
        """Count duplicate filenames within each sanitized source subdirectory."""
        rows = self._conn.execute(
            """
            SELECT source_label, file_name
            FROM batch_items
            WHERE run_id = ? AND file_name != ''
            """,
            (run_id,),
        ).fetchall()
        counts: dict[tuple[str, str], int] = {}
        for r in rows:
            rel = _sanitize_source_subdir(str(r["source_label"]))
            key = (rel.as_posix() if rel is not None else "", str(r["file_name"]))
            counts[key] = counts.get(key, 0) + 1
        return counts


def _supports_kwarg(fn: Any, name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    if name in sig.parameters:
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())


_UNSAFE_SEGMENT_CHARS_RE = re.compile(r'[:*?"<>|\x00-\x1f\x7f]+')


def _sanitize_source_subdir(source_label: str) -> Path | None:
    """Convert an arbitrary source_label (e.g. ``'my_chan/4K Movies'``) into a safe relative Path.

    Guarantees no absolute paths, drive letters, null bytes, control chars, or
    ``..`` / ``.`` traversal segments can ever escape the batch output directory.
    Returns ``None`` if no safe path segments remain.
    """
    if not source_label or not source_label.strip():
        return None

    normalized = source_label.replace("\\", "/")
    safe_parts: list[str] = []
    for raw_seg in normalized.split("/"):
        seg = raw_seg.strip()
        if not seg or seg in (".", ".."):
            continue
        # Reject segments containing parent-traversal sequences or Windows drive prefixes
        # by scrubbing unsafe characters and stripping leading/trailing dots/spaces.
        cleaned = _UNSAFE_SEGMENT_CHARS_RE.sub("_", seg)
        # Collapse any remaining '..' inside a segment so '..foo' cannot look like traversal.
        while ".." in cleaned:
            cleaned = cleaned.replace("..", "_")
        cleaned = cleaned.strip(". ").strip()
        if not cleaned or cleaned in (".", ".."):
            continue
        safe_parts.append(cleaned[:100])
        if len(safe_parts) >= 4:
            break

    if not safe_parts:
        return None
    rel = Path(*safe_parts)
    if rel.is_absolute() or any(p in ("", ".", "..") for p in rel.parts):
        return None
    return rel


def _safe_filename(name: str, msg_id: int, *, force_prefix: bool = False) -> str | None:
    cleaned = ntpath.basename(name.replace("\\", "/")).strip()
    if not cleaned or cleaned in (".", ".."):
        return None
    if force_prefix and msg_id > 0:
        prefix = f"{msg_id}_"
        if not cleaned.startswith(prefix):
            return f"{prefix}{cleaned}"
    return cleaned


class _AggregateMeter:
    """Sliding-window aggregate byte-rate tracker across concurrent file downloads."""

    def __init__(self, *, window_seconds: float = 1.5) -> None:
        self._window = window_seconds
        self._start = time.monotonic()
        self._samples: deque[tuple[float, int]] = deque()
        self._window_bytes = 0
        self.total_bytes = 0
        self.peak_bps = 0.0

    def add_bytes(self, delta: int) -> tuple[float, float, float, float]:
        now = time.monotonic()
        if delta > 0:
            self.total_bytes += delta
            self._samples.append((now, delta))
            self._window_bytes += delta
        cutoff = now - self._window
        while len(self._samples) > 1 and self._samples[0][0] < cutoff:
            _, dropped = self._samples.popleft()
            self._window_bytes -= dropped
        elapsed = max(now - self._start, 1e-6)
        avg_bps = self.total_bytes / elapsed
        if not self._samples:
            inst_bps = 0.0
        elif len(self._samples) == 1:
            inst_bps = self._window_bytes / max(elapsed, 0.05)
        else:
            span = max(now - self._samples[0][0], min(elapsed, 0.05), 1e-3)
            inst_bps = self._window_bytes / span
        if self.total_bytes > 0:
            self.peak_bps = max(self.peak_bps, inst_bps, avg_bps)
        return elapsed, inst_bps, avg_bps, self.peak_bps

    def summary(self) -> tuple[float, float, float]:
        elapsed = max(time.monotonic() - self._start, 1e-6)
        avg_bps = self.total_bytes / elapsed
        peak_bps = max(self.peak_bps, avg_bps) if self.total_bytes > 0 else 0.0
        return elapsed, avg_bps, peak_bps


class BatchDownloader:
    """Concurrent multi-file batch runner backed by SQLite WAL state."""

    def __init__(
        self,
        backend: DownloaderBackend,
        store: BatchQueueStore,
        *,
        run_id: str,
        output_dir: Path,
        concurrency: int = 4,
        skip_existing: bool = True,
        dedupe_names: bool = False,
        resume_files: bool = True,
        no_cache: bool = False,
        max_retries: int = 2,
        on_progress: BatchProgressCallback | None = None,
        organize_by_chat: bool = False,
        fallback_backend: DownloaderBackend | None = None,
    ) -> None:
        self.backend = backend
        self.store = store
        self.run_id = run_id
        self.output_dir = Path(output_dir)
        self.concurrency = max(1, min(16, int(concurrency)))
        self.skip_existing = skip_existing
        self.dedupe_names = dedupe_names
        self.resume_files = resume_files
        self.no_cache = no_cache
        self.max_retries = max(0, int(max_retries))
        self.on_progress = on_progress
        self.organize_by_chat = organize_by_chat
        self.fallback_backend = fallback_backend
        self.started_fallback: bool = False

        self._stop_requested = asyncio.Event()

    def request_stop(self) -> None:
        """Signal graceful stop (no new items claimed; checkpoint in-flight state)."""
        self._stop_requested.set()

    def _resolve_item_output_dir(self, rec: BatchItemRecord, base_resolved: Path) -> Path:
        """Return target directory for *rec*, strictly contained inside ``self.output_dir``."""
        if not self.organize_by_chat or not rec.source_label:
            return self.output_dir
        rel = _sanitize_source_subdir(rec.source_label)
        if rel is None:
            return self.output_dir
        candidate = (base_resolved / rel).resolve()
        if not candidate.is_relative_to(base_resolved):
            return self.output_dir
        return self.output_dir / rel

    async def run(self) -> BatchRunReport:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        base_resolved = self.output_dir.resolve()
        self.store.reset_interrupted_running(self.run_id)
        pending = self.store.list_pending(self.run_id)
        name_counts = self.store.filename_counts(self.run_id)
        scoped_name_counts = (
            self.store.filename_counts_by_source(self.run_id) if self.organize_by_chat else {}
        )
        initial_stats = self.store.stats(self.run_id)

        meter = _AggregateMeter()
        results: list[DownloadResult] = []
        errors: dict[str, str] = {}
        active_items: dict[str, ProgressEvent] = {}
        item_last_bytes: dict[str, int] = {}

        completed_count = initial_stats.completed
        skipped_count = initial_stats.skipped
        failed_count = initial_stats.failed
        total_files = initial_stats.total
        total_known_bytes = initial_stats.total_known_bytes

        queue: asyncio.Queue[BatchItemRecord] = asyncio.Queue()
        for rec in pending:
            queue.put_nowait(rec)

        last_emit = 0.0

        def _emit(*, force: bool = False) -> None:
            nonlocal last_emit
            if self.on_progress is None:
                return
            now = time.monotonic()
            if not force and (now - last_emit) < 0.1:
                return
            last_emit = now
            elapsed, inst_bps, avg_bps, peak_bps = meter.add_bytes(0)
            self.on_progress(
                BatchProgressSnapshot(
                    run_id=self.run_id,
                    total_files=total_files,
                    completed_files=completed_count,
                    skipped_files=skipped_count,
                    failed_files=failed_count,
                    in_flight_files=len(active_items),
                    session_downloaded_bytes=meter.total_bytes,
                    total_known_bytes=total_known_bytes,
                    elapsed_seconds=elapsed,
                    instant_bps=inst_bps,
                    average_bps=avg_bps,
                    peak_bps=peak_bps,
                    active_items=dict(active_items),
                    interrupted=self._stop_requested.is_set(),
                )
            )

        _emit(force=True)

        supports_resume = _supports_kwarg(self.backend.download, "resume")
        supports_no_cache = _supports_kwarg(self.backend.download, "no_cache")

        fallback_lock = asyncio.Lock()
        fallback_started_by_us = False
        fallback_start_error: Exception | None = None
        fb_supports_resume = (
            _supports_kwarg(self.fallback_backend.download, "resume")
            if self.fallback_backend is not None
            else False
        )
        fb_supports_no_cache = (
            _supports_kwarg(self.fallback_backend.download, "no_cache")
            if self.fallback_backend is not None
            else False
        )

        async def _ensure_fallback_started() -> bool:
            nonlocal fallback_started_by_us, fallback_start_error
            if self.fallback_backend is None:
                return False
            if fallback_started_by_us:
                return True
            if fallback_start_error is not None:
                return False
            async with fallback_lock:
                if fallback_started_by_us:
                    return True
                if fallback_start_error is not None:
                    return False
                try:
                    await self.fallback_backend.start()
                    fallback_started_by_us = True
                    self.started_fallback = True
                    return True
                except Exception as start_exc:
                    fallback_start_error = start_exc
                    log.warning(
                        "Failed to start fallback backend %s: %s",
                        self.fallback_backend.name,
                        start_exc,
                    )
                    return False

        async def _worker() -> None:
            nonlocal completed_count, skipped_count, failed_count
            while not self._stop_requested.is_set():
                try:
                    rec = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                item_output_dir = self._resolve_item_output_dir(rec, base_resolved)
                if self.organize_by_chat:
                    rel = _sanitize_source_subdir(rec.source_label)
                    scope_key = (rel.as_posix() if rel is not None else "", rec.file_name)
                    has_name_collision = (
                        bool(rec.file_name) and scoped_name_counts.get(scope_key, 0) > 1
                    )
                else:
                    has_name_collision = (
                        bool(rec.file_name) and name_counts.get(rec.file_name, 0) > 1
                    )

                needs_prefix = self.dedupe_names or has_name_collision
                chosen_name = _safe_filename(
                    rec.file_name,
                    rec.message_id,
                    force_prefix=needs_prefix,
                )

                # Fast disk skip check before hitting Telegram API.
                if self.skip_existing and chosen_name:
                    candidate = item_output_dir / chosen_name
                    if candidate.exists() and candidate.is_file():
                        disk_size = candidate.stat().st_size
                        if rec.file_size <= 0 or disk_size == rec.file_size:
                            self.store.mark_skipped(
                                rec.item_id,
                                output_path=candidate,
                                bytes_on_disk=disk_size,
                            )
                            skipped_count += 1
                            _emit(force=True)
                            continue

                item_output_dir.mkdir(parents=True, exist_ok=True)
                self.store.mark_running(rec.item_id)
                key = rec.target_raw
                item_last_bytes[key] = 0

                def _item_progress(ev: ProgressEvent, _key: str = key) -> None:
                    prev = item_last_bytes.get(_key, 0)
                    delta = max(0, ev.downloaded_bytes - prev)
                    if delta:
                        item_last_bytes[_key] = ev.downloaded_bytes
                        meter.add_bytes(delta)
                    active_items[_key] = ev
                    _emit()

                def _record_success(
                    res: DownloadResult,
                    _key: str = key,
                    _rec: BatchItemRecord = rec,
                ) -> None:
                    nonlocal completed_count
                    prev = item_last_bytes.get(_key, 0)
                    if res.total_bytes > prev:
                        meter.add_bytes(res.total_bytes - prev)
                        item_last_bytes[_key] = res.total_bytes
                    self.store.mark_completed(
                        _rec.item_id,
                        output_path=res.file_path,
                        file_name=res.file_name,
                        bytes_downloaded=res.total_bytes,
                        elapsed_seconds=res.elapsed_seconds,
                    )
                    results.append(res)
                    completed_count += 1

                try:
                    target = parse_target(rec.target_raw)
                    attempt = 0
                    while True:
                        try:
                            dl_kwargs: dict[str, Any] = {
                                "filename": chosen_name,
                                "on_progress": _item_progress,
                                "overwrite": not self.skip_existing,
                            }
                            if supports_no_cache:
                                dl_kwargs["no_cache"] = self.no_cache
                            if supports_resume:
                                dl_kwargs["resume"] = False if self.no_cache else self.resume_files
                            res = await self.backend.download(
                                target,
                                item_output_dir,
                                **dl_kwargs,
                            )
                            _record_success(res)
                            break
                        except FileExistsError:
                            if self.skip_existing and chosen_name:
                                candidate = item_output_dir / chosen_name
                                disk_size = candidate.stat().st_size if candidate.exists() else 0
                                self.store.mark_skipped(
                                    rec.item_id,
                                    output_path=candidate,
                                    bytes_on_disk=disk_size,
                                )
                                skipped_count += 1
                                break
                            raise
                        except asyncio.CancelledError:
                            self.store.mark_pending(rec.item_id)
                            raise
                        except Exception as exc:
                            attempt += 1
                            eligible = is_fallback_eligible_error(exc)
                            if (
                                attempt <= self.max_retries
                                and eligible
                                and not self._stop_requested.is_set()
                            ):
                                backoff = min(0.5 * (2 ** (attempt - 1)), 4.0)
                                log.debug(
                                    "Batch item %s transient error (attempt %d/%d): %s",
                                    rec.target_raw,
                                    attempt,
                                    self.max_retries,
                                    exc,
                                )
                                await asyncio.sleep(backoff)
                                continue

                            # Per-item failover to fallback_backend after primary retries are exhausted.
                            if (
                                eligible
                                and self.fallback_backend is not None
                                and not self._stop_requested.is_set()
                            ):
                                if await _ensure_fallback_started():
                                    item_last_bytes[key] = 0
                                    try:
                                        fb_kwargs: dict[str, Any] = {
                                            "filename": chosen_name,
                                            "on_progress": _item_progress,
                                            "overwrite": not self.skip_existing,
                                        }
                                        if fb_supports_no_cache:
                                            fb_kwargs["no_cache"] = self.no_cache
                                        if fb_supports_resume:
                                            fb_kwargs["resume"] = (
                                                False if self.no_cache else self.resume_files
                                            )
                                        fb_res = await self.fallback_backend.download(
                                            target,
                                            item_output_dir,
                                            **fb_kwargs,
                                        )
                                        fb_res.extra.setdefault("fallback_from", self.backend.name)
                                        _record_success(fb_res)
                                        break
                                    except FileExistsError:
                                        if self.skip_existing and chosen_name:
                                            candidate = item_output_dir / chosen_name
                                            disk_size = (
                                                candidate.stat().st_size
                                                if candidate.exists()
                                                else 0
                                            )
                                            self.store.mark_skipped(
                                                rec.item_id,
                                                output_path=candidate,
                                                bytes_on_disk=disk_size,
                                            )
                                            skipped_count += 1
                                            break
                                        raise
                                    except asyncio.CancelledError:
                                        self.store.mark_pending(rec.item_id)
                                        raise
                                    except Exception as fb_exc:
                                        err_msg = (
                                            f"{type(exc).__name__}: {exc} "
                                            f"(fallback {self.fallback_backend.name} failed: "
                                            f"{type(fb_exc).__name__}: {fb_exc})"
                                        )
                                        self.store.mark_failed(rec.item_id, err_msg)
                                        errors[rec.target_raw] = err_msg
                                        failed_count += 1
                                        break

                            err_msg = f"{type(exc).__name__}: {exc}"
                            self.store.mark_failed(rec.item_id, err_msg)
                            errors[rec.target_raw] = err_msg
                            failed_count += 1
                            break
                finally:
                    active_items.pop(key, None)
                    item_last_bytes.pop(key, None)
                    _emit(force=True)

        worker_count = min(self.concurrency, max(1, len(pending)))
        workers = [asyncio.create_task(_worker()) for _ in range(worker_count)] if pending else []
        try:
            if workers:
                await asyncio.gather(*workers)
        except (KeyboardInterrupt, asyncio.CancelledError):
            self._stop_requested.set()
            for w in workers:
                if not w.done():
                    w.cancel()
            if workers:
                await asyncio.gather(*workers, return_exceptions=True)
            self.store.reset_interrupted_running(self.run_id)
        finally:
            if fallback_started_by_us and self.fallback_backend is not None:
                try:
                    await self.fallback_backend.close()
                except Exception as close_exc:
                    log.debug("Error closing fallback backend: %s", close_exc)

        if self._stop_requested.is_set():
            self.store.reset_interrupted_running(self.run_id)

        elapsed, avg_bps, peak_bps = meter.summary()
        final_stats = self.store.stats(self.run_id)
        _emit(force=True)

        return BatchRunReport(
            run_id=self.run_id,
            backend=self.backend.name,
            state_db=self.store.db_path,
            output_dir=self.output_dir,
            elapsed_seconds=elapsed,
            session_bytes=meter.total_bytes,
            average_bps=avg_bps,
            peak_bps=peak_bps,
            stats=final_stats,
            results=results,
            errors=errors,
            interrupted=self._stop_requested.is_set(),
        )
