"""Comprehensive offline unit tests for Batch v2, public Python SDK, and package exports."""

from __future__ import annotations

import asyncio
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

import telegram_premium_download
from telegram_premium_download import (
    AccountStatus,
    BatchDownloader,
    BatchQueueStore,
    BatchRunReport,
    DownloadResult,
    DownloadTarget,
    ForumTopicInfo,
    MediaFilter,
    MediaItem,
    ProgressEvent,
    Settings,
    TelegramDownloader,
    backends,
    expand_target_spec,
    parse_date_timestamp,
    parse_size_bytes,
    parse_target,
)
from telegram_premium_download.batch import _sanitize_source_subdir


class _FakeSdkBackend:
    """Rich deterministic offline fake backend implementing full v2 capabilities."""

    def __init__(
        self,
        *,
        name: str = "mtproto",
        delay_s: float = 0.01,
        start_delay_s: float = 0.0,
        start_error: Exception | None = None,
        transient_fail_ids: set[int] | None = None,
        perm_fail_ids: set[int] | None = None,
        topics: list[ForumTopicInfo] | None = None,
        media_by_key: dict[tuple[str, str | None], list[MediaItem]] | None = None,
        album_members: dict[int, list[int]] | None = None,
    ) -> None:
        self.name = name
        self.delay_s = delay_s
        self.start_delay_s = start_delay_s
        self.start_error = start_error
        self.transient_fail_ids = set(transient_fail_ids or ())
        self.perm_fail_ids = set(perm_fail_ids or ())
        self.topics = list(topics or [])
        self.media_by_key = dict(media_by_key or {})
        self.album_members = dict(album_members or {})

        self.started = 0
        self.closed = 0
        self.active = 0
        self.max_active = 0
        self.downloads: list[tuple[int, Path, str | None, bool, bool | None]] = []
        self.scan_calls: list[tuple[str | int, str | int | None]] = []

    async def start(self) -> None:
        if self.start_delay_s > 0:
            await asyncio.sleep(self.start_delay_s)
        if self.start_error is not None:
            raise self.start_error
        self.started += 1

    async def close(self) -> None:
        self.closed += 1

    async def authorize(self, **kwargs: Any) -> AccountStatus:
        return AccountStatus(backend=self.name, authorized=True, is_premium=True)

    async def whoami(self) -> AccountStatus:
        return AccountStatus(
            backend=self.name,
            authorized=True,
            user_id=42,
            username="sdk_tester",
            full_name="SDK Tester",
            is_premium=True,
            dc_id=2,
        )

    async def list_forum_topics(self, chat_ref: str | int) -> list[ForumTopicInfo]:
        _ = chat_ref
        return list(self.topics)

    async def list_saved_media(self, limit: int = 20) -> list[MediaItem]:
        return self.media_by_key.get(("me", None), [])[:limit]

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
        self.scan_calls.append((chat_ref, topic))
        key = (str(chat_ref), str(topic) if topic is not None else None)
        source = self.media_by_key.get(key)
        if source is None:
            source = self.media_by_key.get((str(chat_ref), None), [])

        matched: list[MediaItem] = []
        for it in source:
            if min_id is not None and it.message_id < min_id:
                continue
            if max_id is not None and it.message_id > max_id:
                continue
            if media_types and it.media_type.lower() not in {t.lower() for t in media_types}:
                continue
            if media_filter is not None and not media_filter.matches(it):
                continue
            matched.append(it)
            if limit is not None and len(matched) >= limit:
                break

        if on_page is not None and matched:
            # Simulate streaming pages of 2 items.
            for idx in range(0, len(matched), 2):
                on_page(matched[idx : idx + 2])
        return matched

    async def expand_media_group(self, target: DownloadTarget) -> list[DownloadTarget]:
        ids = self.album_members.get(target.message_id)
        if not ids:
            return [target]
        return [
            DownloadTarget(
                raw=f"{target.chat_ref or 'me'}:{mid}",
                kind=target.kind,
                message_id=mid,
                username=target.username,
                channel_id=target.channel_id,
                chat_ref=target.chat_ref,
            )
            for mid in sorted(ids)
        ]

    async def download(
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: Any = None,
        overwrite: bool = True,
        no_cache: bool = False,
        resume: bool | None = None,
    ) -> DownloadResult:
        _ = no_cache
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await asyncio.sleep(self.delay_s)
            if target.message_id in self.perm_fail_ids:
                raise ValueError(f"Message {target.message_id} has no downloadable media")
            if target.message_id in self.transient_fail_ids:
                raise ConnectionResetError(f"transient reset on msg {target.message_id}")

            fname = filename or f"file_{target.message_id}.bin"
            dest = Path(output_dir) / fname
            if dest.exists() and not overwrite:
                raise FileExistsError(f"{dest} already exists")
            dest.parent.mkdir(parents=True, exist_ok=True)
            payload = f"{self.name}-payload-{target.message_id}".encode() * 64
            dest.write_bytes(payload)
            self.downloads.append(
                (target.message_id, Path(output_dir), filename, overwrite, resume)
            )

            if on_progress is not None:
                on_progress(
                    ProgressEvent(
                        downloaded_bytes=len(payload),
                        total_bytes=len(payload),
                        elapsed_seconds=max(self.delay_s, 1e-4),
                        instant_bps=len(payload) / max(self.delay_s, 1e-4),
                        average_bps=len(payload) / max(self.delay_s, 1e-4),
                        peak_bps=len(payload) / max(self.delay_s, 1e-4),
                        file_name=fname,
                    )
                )

            return DownloadResult(
                backend=self.name,
                file_path=dest,
                file_name=fname,
                total_bytes=len(payload),
                elapsed_seconds=max(self.delay_s, 1e-4),
                average_bps=len(payload) / max(self.delay_s, 1e-4),
                peak_bps=len(payload) / max(self.delay_s, 1e-4),
                is_premium=True,
            )
        finally:
            self.active -= 1


class _MinimalLegacyBackend:
    """Minimal backend without list_forum_topics / media_filter / on_page / expand_media_group."""

    name = "tdlib"

    def __init__(self, items: list[MediaItem]) -> None:
        self._items = items
        self.started = 0
        self.closed = 0

    async def start(self) -> None:
        self.started += 1

    async def close(self) -> None:
        self.closed += 1

    async def authorize(self, **kwargs: Any) -> AccountStatus:
        return AccountStatus(backend=self.name, authorized=True)

    async def whoami(self) -> AccountStatus:
        return AccountStatus(backend=self.name, authorized=True)

    async def list_saved_media(self, limit: int = 20) -> list[MediaItem]:
        return self._items[:limit]

    async def list_chat_media(
        self,
        chat_ref: str | int,
        *,
        min_id: int | None = None,
        max_id: int | None = None,
        limit: int | None = None,
        media_types: set[str] | None = None,
    ) -> list[MediaItem]:
        _ = (chat_ref, min_id, max_id, media_types)
        return self._items[:limit] if limit is not None else list(self._items)

    async def download(
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: Any = None,
        overwrite: bool = True,
    ) -> DownloadResult:
        _ = (on_progress, overwrite)
        fname = filename or f"legacy_{target.message_id}.bin"
        dest = Path(output_dir) / fname
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"legacy")
        return DownloadResult(
            backend=self.name,
            file_path=dest,
            file_name=fname,
            total_bytes=6,
            elapsed_seconds=0.01,
            average_bps=600.0,
            peak_bps=600.0,
        )


# ---------------------------------------------------------------------------
# 1. Batch v2: SQLite Migration, source_label, --by-chat, & Per-Item Failover
# ---------------------------------------------------------------------------


class TestBatchSchemaMigration:
    def test_auto_migrates_v030_database_without_source_label(self, tmp_path: Path) -> None:
        db = tmp_path / "legacy_v030.db"
        conn = sqlite3.connect(str(db))
        conn.executescript(
            """
            CREATE TABLE batch_runs (
                run_id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                backend TEXT NOT NULL,
                output_dir TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE batch_items (
                item_id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                target_raw TEXT NOT NULL,
                message_id INTEGER NOT NULL DEFAULT 0,
                file_name TEXT NOT NULL DEFAULT '',
                file_size INTEGER NOT NULL DEFAULT 0,
                media_type TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'pending',
                output_path TEXT NOT NULL DEFAULT '',
                bytes_downloaded INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                elapsed_seconds REAL NOT NULL DEFAULT 0.0,
                updated_at REAL NOT NULL,
                UNIQUE(run_id, target_raw)
            );
            """
        )
        now = time.time()
        conn.execute(
            "INSERT INTO batch_runs VALUES (?, ?, ?, ?, ?, ?)",
            ("old_job", "me", "mtproto", str(tmp_path / "out"), now, now),
        )
        conn.execute(
            """
            INSERT INTO batch_items (
                run_id, target_raw, message_id, file_name, file_size, media_type, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("old_job", "me:10", 10, "legacy.mp4", 1234, "video", now),
        )
        conn.commit()
        conn.close()

        # Opening with upgraded BatchQueueStore migrates transparently!
        with BatchQueueStore(db) as store:
            cols = {
                row["name"]
                for row in store._conn.execute("PRAGMA table_info(batch_items)").fetchall()
            }
            assert "source_label" in cols

            pending_before = store.list_pending("old_job")
            assert len(pending_before) == 1
            assert pending_before[0].file_name == "legacy.mp4"
            assert pending_before[0].source_label == ""

            added = store.enqueue_media_items(
                "old_job",
                [
                    MediaItem(
                        chat_id=100,
                        message_id=11,
                        file_name="new.mp4",
                        file_size=5678,
                        media_type="video",
                        link_hint="@chan_a:11",
                        source_label="chan_a/4K Movies",
                    )
                ],
            )
            assert added == 1

            pending_after = store.list_pending("old_job")
            assert len(pending_after) == 2
            assert pending_after[1].source_label == "chan_a/4K Movies"


class TestByChatSanitizationAndExecution:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("", None),
            ("   ", None),
            ("../../../", None),
            ("././..", None),
            ("my_channel", Path("my_channel")),
            ("my_channel/4K Movies", Path("my_channel/4K Movies")),
            ("../../etc/passwd", Path("etc/passwd")),
            ("/etc/passwd", Path("etc/passwd")),
            ("..\\..\\windows\\system32", Path("windows/system32")),
            ("C:\\Users\\evil", Path("C_/Users/evil")),
            ('chan:bad*?"<>|/topic\x00name', Path("chan_bad_/topic_name")),
            ("..hidden/foo..bar", Path("_hidden/foo_bar")),
        ],
    )
    def test_sanitize_source_subdir_blocks_traversal(self, raw: str, expected: Path | None) -> None:
        rel = _sanitize_source_subdir(raw)
        assert rel == expected
        if rel is not None:
            assert not rel.is_absolute()
            assert ".." not in rel.parts
            assert "." not in rel.parts

    async def test_organize_by_chat_subdirs_and_skip_existing(self, tmp_path: Path) -> None:
        db = tmp_path / "by_chat.db"
        out_dir = tmp_path / "downloads"
        out_dir.mkdir()

        # Pre-create existing file ONLY in chan_a subdir with exact matching size.
        chan_a_dir = out_dir / "chan_a"
        chan_a_dir.mkdir(parents=True)
        payload_1 = b"mtproto-payload-1" * 64
        (chan_a_dir / "episode.mp4").write_bytes(payload_1)

        items = [
            MediaItem(
                chat_id=1,
                message_id=1,
                file_name="episode.mp4",
                file_size=len(payload_1),
                media_type="video",
                link_hint="@chan_a:1",
                source_label="chan_a",
            ),
            # Same filename in chan_b must NOT be skipped and must NOT get prefixed!
            MediaItem(
                chat_id=2,
                message_id=2,
                file_name="episode.mp4",
                file_size=4096,
                media_type="video",
                link_hint="@chan_b:2",
                source_label="chan_b/Season 1",
            ),
            # Duplicate filename inside chan_b/Season 1 SHOULD get auto-prefixed!
            MediaItem(
                chat_id=2,
                message_id=3,
                file_name="dup.mkv",
                file_size=4096,
                media_type="video",
                link_hint="@chan_b:3",
                source_label="chan_b/Season 1",
            ),
            MediaItem(
                chat_id=2,
                message_id=4,
                file_name="dup.mkv",
                file_size=4096,
                media_type="video",
                link_hint="@chan_b:4",
                source_label="chan_b/Season 1",
            ),
            # Path traversal attempt must remain strictly inside out_dir!
            MediaItem(
                chat_id=3,
                message_id=5,
                file_name="safe.bin",
                file_size=4096,
                media_type="document",
                link_hint="@evil:5",
                source_label="../../escaped_outside",
            ),
            # Pure traversal falls back directly into out_dir.
            MediaItem(
                chat_id=4,
                message_id=6,
                file_name="root_item.bin",
                file_size=4096,
                media_type="document",
                link_hint="me:6",
                source_label="../../../",
            ),
        ]

        backend = _FakeSdkBackend(delay_s=0.005)
        with BatchQueueStore(db) as store:
            store.ensure_run("bychat", source="multi", backend="mtproto", output_dir=out_dir)
            store.enqueue_media_items("bychat", items)
            dl = BatchDownloader(
                backend,
                store,
                run_id="bychat",
                output_dir=out_dir,
                concurrency=4,
                skip_existing=True,
                dedupe_names=False,
                organize_by_chat=True,
            )
            report = await dl.run()

        assert report.stats.skipped == 1
        assert report.stats.completed == 5
        assert report.stats.failed == 0

        assert (out_dir / "chan_b" / "Season 1" / "episode.mp4").is_file()
        assert (out_dir / "chan_b" / "Season 1" / "3_dup.mkv").is_file()
        assert (out_dir / "chan_b" / "Season 1" / "4_dup.mkv").is_file()
        assert (out_dir / "escaped_outside" / "safe.bin").is_file()
        assert not (tmp_path / "escaped_outside").exists()
        assert (out_dir / "root_item.bin").is_file()


class TestBatchPerItemFailover:
    async def test_lazy_single_start_failover_and_clean_close(self, tmp_path: Path) -> None:
        db = tmp_path / "failover.db"
        out_dir = tmp_path / "out"

        items = [
            MediaItem(1, i, f"f{i}.bin", 1024, link_hint=f"me:{i}", source_label="saved")
            for i in range(1, 7)
        ]

        # Items 2, 3, 4, 5 always fail transiently on primary; item 6 fails permanently.
        primary = _FakeSdkBackend(
            name="mtproto",
            delay_s=0.005,
            transient_fail_ids={2, 3, 4, 5},
            perm_fail_ids={6},
        )
        fallback = _FakeSdkBackend(
            name="tdlib",
            delay_s=0.005,
            start_delay_s=0.03,  # exercises asyncio.Lock under concurrent failovers!
        )

        with BatchQueueStore(db) as store:
            store.ensure_run("fo_job", source="me", backend="mtproto", output_dir=out_dir)
            store.enqueue_media_items("fo_job", items)
            dl = BatchDownloader(
                primary,
                store,
                run_id="fo_job",
                output_dir=out_dir,
                concurrency=4,
                max_retries=0,  # fail over immediately after first transient error
                organize_by_chat=True,
                fallback_backend=fallback,
            )
            report = await dl.run()

        assert dl.started_fallback is True
        assert fallback.started == 1  # lock prevented duplicate starts!
        assert fallback.closed == 1  # cleanly closed in finally!
        assert report.stats.completed == 5
        assert report.stats.failed == 1
        assert "me:6" in report.errors

        fb_results = [r for r in report.results if r.backend == "tdlib"]
        assert len(fb_results) == 4
        assert all(r.extra.get("fallback_from") == "mtproto" for r in fb_results)
        assert all((out_dir / "saved" / f"f{i}.bin").is_file() for i in range(1, 6))

    async def test_fallback_not_started_when_unneeded_or_only_permanent_errors(
        self, tmp_path: Path
    ) -> None:
        db = tmp_path / "no_fo.db"
        out_dir = tmp_path / "out"
        items = [
            MediaItem(1, 1, "ok.bin", 1024, link_hint="me:1"),
            MediaItem(1, 2, "perm.bin", 1024, link_hint="me:2"),
        ]
        primary = _FakeSdkBackend(name="mtproto", delay_s=0.002, perm_fail_ids={2})
        fallback = _FakeSdkBackend(name="tdlib", delay_s=0.002)

        with BatchQueueStore(db) as store:
            store.ensure_run("no_fo", source="me", backend="mtproto", output_dir=out_dir)
            store.enqueue_media_items("no_fo", items)
            dl = BatchDownloader(
                primary,
                store,
                run_id="no_fo",
                output_dir=out_dir,
                concurrency=2,
                max_retries=1,
                fallback_backend=fallback,
            )
            report = await dl.run()

        assert dl.started_fallback is False
        assert fallback.started == 0
        assert fallback.closed == 0
        assert report.stats.completed == 1
        assert report.stats.failed == 1

    async def test_fallback_failure_records_combined_error(self, tmp_path: Path) -> None:
        db = tmp_path / "both_fail.db"
        out_dir = tmp_path / "out"
        primary = _FakeSdkBackend(name="mtproto", delay_s=0.002, transient_fail_ids={1})
        fallback = _FakeSdkBackend(name="tdlib", delay_s=0.002, transient_fail_ids={1})

        with BatchQueueStore(db) as store:
            store.ensure_run("bf", source="me", backend="mtproto", output_dir=out_dir)
            store.enqueue_targets("bf", ["me:1"])
            dl = BatchDownloader(
                primary,
                store,
                run_id="bf",
                output_dir=out_dir,
                concurrency=1,
                max_retries=0,
                fallback_backend=fallback,
            )
            report = await dl.run()

        assert fallback.started == 1
        assert fallback.closed == 1
        assert report.stats.failed == 1
        assert "fallback tdlib failed" in report.errors["me:1"]


# ---------------------------------------------------------------------------
# 2. Public Python SDK (`TelegramDownloader`)
# ---------------------------------------------------------------------------


class TestTelegramDownloaderSDK:
    def test_init_overrides_and_validation(self, tmp_path: Path) -> None:
        base = Settings(
            api_id=111,
            api_hash="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            data_dir=tmp_path / "base_data",
            download_dir=tmp_path / "base_dl",
        )
        dl = TelegramDownloader(
            settings=base,
            api_id=222,
            data_dir=tmp_path / "override_data",
            download_dir=str(tmp_path / "override_dl"),
            connections=2,
            pipeline=16,
            chunk_size=262144,
        )
        # Base Settings object is not mutated.
        assert base.api_id == 111
        assert dl.settings.api_id == 222
        assert dl.settings.api_hash == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        assert dl.settings.data_dir == tmp_path / "override_data"
        assert dl.settings.download_dir == tmp_path / "override_dl"
        assert dl.settings.mtproto_connections == 2
        assert dl.settings.mtproto_pipeline == 16
        assert dl.settings.mtproto_chunk_size == 262144

        with pytest.raises(ValueError, match="Unknown backend choice"):
            TelegramDownloader(backend="invalid")  # type: ignore[arg-type]

        with pytest.raises(ValidationError):
            TelegramDownloader(chunk_size=12345)

    async def test_lifecycle_whoami_topics_and_list_media(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake = _FakeSdkBackend(
            name="mtproto",
            topics=[
                ForumTopicInfo(id=1, name="General", is_pinned=True),
                ForumTopicInfo(id=42, name="4K Movies", unread_count=5),
            ],
            media_by_key={
                ("@movies", "4K Movies"): [
                    MediaItem(
                        chat_id=-1001,
                        message_id=10,
                        file_name="film.mp4",
                        file_size=50_000_000,
                        media_type="video",
                        link_hint="@movies:10",
                    ),
                    MediaItem(
                        chat_id=-1001,
                        message_id=11,
                        file_name="poster.jpg",
                        file_size=200_000,
                        media_type="photo",
                        link_hint="@movies:11",
                    ),
                ]
            },
        )
        monkeypatch.setattr(backends, "create_backend", lambda name, settings: fake)

        async with TelegramDownloader(
            api_id=1,
            api_hash="0123456789abcdef0123456789abcdef",
            backend="mtproto",
            data_dir=tmp_path / "state",
            download_dir=tmp_path / "dl",
        ) as dl:
            assert dl.is_started is True
            assert dl.active_backend == "mtproto"
            # Calling start() again is idempotent.
            await dl.start()
            assert fake.started == 1

            me = await dl.whoami()
            assert me.authorized is True
            assert me.is_premium is True
            assert me.username == "sdk_tester"

            topics = await dl.list_topics("@movies")
            assert [t.name for t in topics] == ["General", "4K Movies"]

            vids = await dl.list_media(
                "@movies",
                topic="4K Movies",
                media_filter=MediaFilter(include_globs=["*.mp4"], min_size=10_000_000),
            )
            assert [v.file_name for v in vids] == ["film.mp4"]

        assert dl.is_started is False
        assert fake.closed == 1

    async def test_list_media_client_side_filter_and_missing_topics(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        legacy = _MinimalLegacyBackend(
            items=[
                MediaItem(1, 1, "keep.mp4", 20_000_000, media_type="video", link_hint="me:1"),
                MediaItem(1, 2, "skip.jpg", 10_000, media_type="photo", link_hint="me:2"),
                MediaItem(1, 3, "keep2.mp4", 30_000_000, media_type="video", link_hint="me:3"),
            ]
        )
        monkeypatch.setattr(backends, "create_backend", lambda name, settings: legacy)

        async with TelegramDownloader(backend="tdlib", data_dir=tmp_path / "state") as dl:
            with pytest.raises(NotImplementedError, match="forum topics"):
                await dl.list_topics("@some_forum")

            pages: list[int] = []
            filtered = await dl.list_media(
                "me",
                limit=1,
                media_filter=MediaFilter(include_globs=["*.mp4"]),
                on_page=lambda p: pages.append(len(p)),
            )
            assert [it.file_name for it in filtered] == ["keep.mp4"]
            assert pages == [1]

    async def test_download_single_album_and_auto_failover(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        primary = _FakeSdkBackend(
            name="mtproto",
            transient_fail_ids={20},
            perm_fail_ids={30},
            album_members={50: [50, 51, 52]},
        )
        fallback = _FakeSdkBackend(name="tdlib")

        def _factory(name: str, settings: Settings) -> Any:
            return primary if name == "mtproto" else fallback

        monkeypatch.setattr(backends, "create_backend", _factory)
        monkeypatch.setattr(
            backends,
            "resolve_backend_plan",
            lambda choice, settings, mtproto_tuned=False: ["mtproto", "tdlib"],
        )

        out = tmp_path / "out"
        async with TelegramDownloader(
            backend="auto", data_dir=tmp_path / "state", download_dir=out
        ) as dl:
            # 1. Normal single download
            r1 = await dl.download("me:10", filename="single.bin", resume=True)
            assert isinstance(r1, DownloadResult)
            assert r1.backend == "mtproto"
            assert (out / "single.bin").is_file()
            assert fallback.started == 0

            # 2. Album expansion (album=True -> list[DownloadResult])
            album_res = await dl.download("https://t.me/chan/50", filename="clip.mp4", album=True)
            assert isinstance(album_res, list)
            assert len(album_res) == 3
            assert [r.file_name for r in album_res] == ["clip_1.mp4", "clip_2.mp4", "clip_3.mp4"]
            assert all(r.file_path.is_file() for r in album_res)

            # 3. Permanent error does NOT fail over
            with pytest.raises(ValueError, match="no downloadable media"):
                await dl.download("me:30")
            assert fallback.started == 0

            # 4. Transient error triggers automatic failover to tdlib
            r_fb = await dl.download("me:20")
            assert r_fb.backend == "tdlib"
            assert r_fb.extra.get("fallback_from") == "mtproto"
            assert fallback.started == 1

        assert primary.closed == 1
        assert fallback.closed == 1

    async def test_startup_failover_when_primary_start_raises_transient(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bad_primary = _FakeSdkBackend(name="mtproto", start_error=ConnectionError("DC unreachable"))
        good_fallback = _FakeSdkBackend(name="tdlib")

        monkeypatch.setattr(
            backends,
            "create_backend",
            lambda name, settings: bad_primary if name == "mtproto" else good_fallback,
        )
        monkeypatch.setattr(
            backends,
            "resolve_backend_plan",
            lambda choice, settings, mtproto_tuned=False: ["mtproto", "tdlib"],
        )

        async with TelegramDownloader(backend="auto", data_dir=tmp_path / "state") as dl:
            assert dl.active_backend == "tdlib"
            res = await dl.download("me:7", output_dir=tmp_path / "out")
            assert res.backend == "tdlib"

        assert bad_primary.closed == 1
        assert good_fallback.closed == 1

    async def test_download_many_ranges_concurrency_and_continue_on_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake = _FakeSdkBackend(name="mtproto", delay_s=0.03, perm_fail_ids={3})
        monkeypatch.setattr(backends, "create_backend", lambda name, settings: fake)

        out = tmp_path / "many"
        async with TelegramDownloader(backend="mtproto", data_dir=tmp_path / "state") as dl:
            results = await dl.download_many(
                ["me:1-5", parse_target("me:6")],
                output_dir=out,
                concurrency=3,
                continue_on_error=True,
            )
            assert fake.started == 1
            assert 2 <= fake.max_active <= 3
            assert [r.file_name for r in results] == [
                "file_1.bin",
                "file_2.bin",
                "file_4.bin",
                "file_5.bin",
                "file_6.bin",
            ]

            with pytest.raises(ValueError, match="no downloadable media"):
                await dl.download_many(
                    ["me:2-4"],
                    output_dir=out,
                    concurrency=2,
                    continue_on_error=False,
                )

    async def test_download_chat_multi_channel_by_chat_filter_and_failover(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        primary = _FakeSdkBackend(
            name="mtproto",
            delay_s=0.005,
            transient_fail_ids={202},  # fails over to tdlib inside BatchDownloader!
            media_by_key={
                ("@chan_a", None): [
                    MediaItem(
                        chat_id=-1001,
                        message_id=101,
                        file_name="a1.mp4",
                        file_size=10_000_000,
                        media_type="video",
                        link_hint="@chan_a:101",
                        source_label="chan_a",
                    ),
                    MediaItem(
                        chat_id=-1001,
                        message_id=102,
                        file_name="thumb.jpg",
                        file_size=50_000,
                        media_type="photo",
                        link_hint="@chan_a:102",
                        source_label="chan_a",
                    ),
                ],
                ("@chan_b", None): [
                    MediaItem(
                        chat_id=-1002,
                        message_id=201,
                        file_name="b1.mp4",
                        file_size=20_000_000,
                        media_type="video",
                        link_hint="@chan_b:201",
                        source_label="",  # SDK derives default source_label="chan_b"
                    ),
                    MediaItem(
                        chat_id=-1002,
                        message_id=202,
                        file_name="b2.mp4",
                        file_size=25_000_000,
                        media_type="video",
                        link_hint="@chan_b:202",
                        source_label="chan_b",
                    ),
                ],
            },
        )
        fallback = _FakeSdkBackend(name="tdlib", delay_s=0.005)

        monkeypatch.setattr(
            backends,
            "create_backend",
            lambda name, settings: primary if name == "mtproto" else fallback,
        )
        monkeypatch.setattr(
            backends,
            "resolve_backend_plan",
            lambda choice, settings, mtproto_tuned=False: ["mtproto", "tdlib"],
        )

        out = tmp_path / "chat_out"
        db = tmp_path / "sdk_jobs.db"
        async with TelegramDownloader(backend="auto", data_dir=tmp_path / "state") as dl:
            report = await dl.download_chat(
                ["@chan_a", "@chan_b"],
                output_dir=out,
                job="multi_vid",
                state_db=db,
                concurrency=3,
                media_filter=MediaFilter(include_globs=["*.mp4"]),
                organize_by_chat=True,
                dedupe_names=False,
            )

        assert isinstance(report, BatchRunReport)
        assert report.stats.total == 3
        assert report.stats.completed == 3
        assert report.stats.failed == 0
        assert (out / "chan_a" / "a1.mp4").is_file()
        assert (out / "chan_b" / "b1.mp4").is_file()
        assert (out / "chan_b" / "b2.mp4").is_file()
        assert not (out / "chan_a" / "thumb.jpg").exists()
        assert fallback.started == 1
        assert fallback.closed == 1

    async def test_download_chat_topic_pairing_rules(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fake = _FakeSdkBackend(name="mtproto", delay_s=0.002)
        monkeypatch.setattr(backends, "create_backend", lambda name, settings: fake)

        async with TelegramDownloader(backend="mtproto", data_dir=tmp_path / "state") as dl:
            # 1 chat + N topics
            await dl.download_chat(
                "@forum",
                output_dir=tmp_path / "o1",
                topics=["Movies", "Series"],
                state_db=tmp_path / "t1.db",
            )
            assert fake.scan_calls == [("@forum", "Movies"), ("@forum", "Series")]

            # Mismatched chat/topic counts raise ValueError
            with pytest.raises(ValueError, match="Cannot pair 2 chats with 3 topics"):
                await dl.download_chat(
                    ["@a", "@b"],
                    output_dir=tmp_path / "o2",
                    topics=["t1", "t2", "t3"],
                )


# ---------------------------------------------------------------------------
# 3. Public Package Exports (`__init__.py`)
# ---------------------------------------------------------------------------


class TestPublicExports:
    def test_all_exports_resolve_cleanly(self) -> None:
        expected = {
            "__version__",
            "main",
            "TelegramDownloader",
            "Settings",
            "DownloadResult",
            "DownloadTarget",
            "AccountStatus",
            "MediaItem",
            "MediaFilter",
            "ForumTopicInfo",
            "ProgressEvent",
            "BatchRunReport",
            "BatchQueueStore",
            "BatchDownloader",
            "parse_target",
            "expand_target_spec",
            "parse_size_bytes",
            "parse_date_timestamp",
        }
        assert expected.issubset(set(telegram_premium_download.__all__))
        assert telegram_premium_download.__version__.count(".") == 2
        assert set(expected).issubset(set(dir(telegram_premium_download)))

        # Smoke-check utility exports work directly from top-level package
        assert parse_size_bytes("10MB") == 10_000_000
        assert parse_date_timestamp("2026-01-01") > 0
        assert len(expand_target_spec("me:1-3")) == 3
        assert parse_target("me:9").message_id == 9

        with pytest.raises(AttributeError):
            _ = telegram_premium_download.nonexistent_export_xyz  # type: ignore[attr-defined]

    def test_top_level_import_stays_lazy(self) -> None:
        code = (
            "import sys, telegram_premium_download as pkg; "
            "heavy = [m for m in ('pyrogram', 'tdjson', 'typer', 'rich', 'sqlite3') if m in sys.modules]; "
            "assert not heavy, f'eagerly imported: {heavy}'; "
            "assert pkg.__version__.count('.') == 2"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
