"""Shared data models for download targets, progress events, and results."""

from __future__ import annotations

import fnmatch
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

TargetKind = Literal["public_link", "private_link", "saved_messages", "chat_message"]


@dataclass(slots=True)
class DownloadTarget:
    """Parsed reference to a specific Telegram message containing downloadable media."""

    raw: str
    kind: TargetKind
    message_id: int
    username: str | None = None
    channel_id: int | None = None
    chat_ref: str | int | None = None


@dataclass(slots=True)
class AccountStatus:
    """Authenticated user account details and backend engine parameters."""

    backend: str
    authorized: bool
    user_id: int | None = None
    username: str | None = None
    full_name: str | None = None
    is_premium: bool = False
    dc_id: int | None = None
    engine_version: str = ""
    extra: dict[str, object] = field(default_factory=dict)


@dataclass(slots=True)
class ChatSummary:
    """Compact metadata for a Telegram chat, group, or channel shown in interactive pickers."""

    id: int
    title: str
    chat_ref: str | int
    username: str | None = None
    chat_type: str = "chat"
    is_forum: bool = False


@dataclass(slots=True)
class ForumTopicInfo:
    """Metadata describing a Forum Topic inside a Telegram supergroup."""

    id: int
    name: str
    unread_count: int = 0
    is_closed: bool = False
    is_pinned: bool = False


@dataclass(slots=True)
class MediaItem:
    """Summary of a downloadable media message (e.g. from Saved Messages or chat/topic scan)."""

    chat_id: int
    message_id: int
    file_name: str
    file_size: int
    mime_type: str = ""
    media_type: str = "document"
    caption: str = ""
    link_hint: str = ""
    date: float | None = None
    source_label: str = ""
    media_group_id: str | None = None


@dataclass(slots=True)
class MediaFilter:
    """Flexible filter predicate for selecting specific files during chat/topic scans."""

    media_types: set[str] | None = None
    include_globs: list[str] = field(default_factory=list)
    exclude_globs: list[str] = field(default_factory=list)
    min_size: int | None = None
    max_size: int | None = None
    match_text: str | None = None
    after: float | None = None
    before: float | None = None

    def matches(self, item: MediaItem) -> bool:
        """Return True if *item* satisfies all configured filter constraints."""
        if self.media_types:
            allowed = {t.strip().lower() for t in self.media_types if t.strip()}
            if allowed and item.media_type.lower() not in allowed:
                return False

        if self.min_size is not None and item.file_size > 0 and item.file_size < self.min_size:
            return False
        if self.max_size is not None and item.file_size > 0 and item.file_size > self.max_size:
            return False

        if self.after is not None and item.date is not None and item.date < self.after:
            return False
        if self.before is not None and item.date is not None and item.date > self.before:
            return False

        name_lower = item.file_name.lower()
        if self.include_globs:
            if not any(
                fnmatch.fnmatch(name_lower, pat.strip().lower())
                for pat in self.include_globs
                if pat.strip()
            ):
                return False

        if self.exclude_globs:
            if any(
                fnmatch.fnmatch(name_lower, pat.strip().lower())
                for pat in self.exclude_globs
                if pat.strip()
            ):
                return False

        if self.match_text:
            needle = self.match_text.strip().lower()
            if needle and needle not in name_lower and needle not in item.caption.lower():
                return False

        return True

    @property
    def is_active(self) -> bool:
        return bool(
            self.media_types
            or self.include_globs
            or self.exclude_globs
            or self.min_size is not None
            or self.max_size is not None
            or self.match_text
            or self.after is not None
            or self.before is not None
        )


@dataclass(slots=True)
class ProgressEvent:
    """Real-time progress update emitted during a file download."""

    downloaded_bytes: int
    total_bytes: int
    elapsed_seconds: float
    instant_bps: float
    average_bps: float
    peak_bps: float
    active_connections: int = 1
    in_flight_requests: int = 1
    dc_id: int | None = None
    is_media_dc: bool | None = None
    is_cdn: bool = False
    file_name: str = ""
    healthy_connections: int | None = None
    window_limit: int | None = None
    retries: int = 0
    resets: int = 0
    hedged_requests: int = 0
    resumed_bytes: int = 0
    status_note: str = ""


@dataclass(slots=True)
class DownloadResult:
    """Final metrics and file output returned after completing a download."""

    backend: str
    file_path: Path
    file_name: str
    total_bytes: int
    elapsed_seconds: float
    average_bps: float
    peak_bps: float
    is_premium: bool = False
    dc_id: int | None = None
    is_media_dc: bool | None = None
    is_cdn: bool = False
    connections: int = 1
    pipeline_depth: int = 1
    chunk_size: int | None = None
    flood_waits: int = 0
    retries: int = 0
    restarted_for_premium: bool = False
    resets: int = 0
    hedged_requests: int = 0
    hedged_wins: int = 0
    resumed_bytes: int = 0
    finalize_seconds: float = 0.0
    extra: dict[str, object] = field(default_factory=dict)

    @property
    def average_mbps(self) -> float:
        """Average throughput in MiB/s (1 MiB = 1,048,576 bytes)."""
        return self.average_bps / (1024 * 1024)

    @property
    def peak_mbps(self) -> float:
        """Peak throughput in MiB/s."""
        return self.peak_bps / (1024 * 1024)

    @property
    def average_mbs_decimal(self) -> float:
        """Average throughput in MB/s (decimal 10^6 bytes/s)."""
        return self.average_bps / 1_000_000


@dataclass(slots=True)
class BenchmarkComparison:
    """Side-by-side benchmark run results across one or more backends."""

    target: str
    results: list[DownloadResult] = field(default_factory=list)
    errors: dict[str, str] = field(default_factory=dict)
