"""Offline unit and CLI tests for the SQLite concurrent batch downloader."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from rich.console import Console
from typer.testing import CliRunner

from telegram_premium_download import backends, cli
from telegram_premium_download.batch import (
    BatchDownloader,
    BatchProgressSnapshot,
    BatchQueueStore,
)
from telegram_premium_download.models import (
    AccountStatus,
    DownloadResult,
    DownloadTarget,
    MediaItem,
    ProgressEvent,
)
from telegram_premium_download.progress import (
    BatchProgressDisplay,
    render_batch_run_report,
)

runner = CliRunner(env={"COLUMNS": "120"})


class _FakeBatchBackend:
    """Deterministic async fake backend for concurrent batch testing."""

    def __init__(
        self,
        *,
        name: str = "mtproto",
        delay_s: float = 0.02,
        fail_once_ids: set[int] | None = None,
        perm_fail_ids: set[int] | None = None,
        media_items: list[MediaItem] | None = None,
    ) -> None:
        self.name = name
        self.delay_s = delay_s
        self.fail_once_ids = set(fail_once_ids or ())
        self.perm_fail_ids = set(perm_fail_ids or ())
        self.media_items = list(media_items or [])
        self.started = 0
        self.closed = 0
        self.active = 0
        self.max_active = 0
        self.downloads: list[tuple[int, str]] = []

    async def start(self) -> None:
        self.started += 1

    async def close(self) -> None:
        self.closed += 1

    async def authorize(self, **kwargs: Any) -> AccountStatus:
        return AccountStatus(backend=self.name, authorized=True, is_premium=True)

    async def whoami(self) -> AccountStatus:
        return AccountStatus(backend=self.name, authorized=True, is_premium=True)

    async def list_saved_media(self, limit: int = 20) -> list[MediaItem]:
        return self.media_items[:limit]

    async def list_chat_media(
        self,
        chat_ref: str | int,
        *,
        min_id: int | None = None,
        max_id: int | None = None,
        limit: int | None = None,
        media_types: set[str] | None = None,
    ) -> list[MediaItem]:
        out: list[MediaItem] = []
        for it in self.media_items:
            if min_id is not None and it.message_id < min_id:
                continue
            if max_id is not None and it.message_id > max_id:
                continue
            if media_types and it.media_type.lower() not in media_types:
                continue
            out.append(it)
            if limit is not None and len(out) >= limit:
                break
        return out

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
        _ = (overwrite, no_cache, resume)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            await asyncio.sleep(self.delay_s)
            if target.message_id in self.perm_fail_ids:
                raise ValueError(f"Message {target.message_id} has no downloadable media")
            if target.message_id in self.fail_once_ids:
                self.fail_once_ids.remove(target.message_id)
                raise ConnectionResetError("transient socket reset")

            fname = filename or f"file_{target.message_id}.bin"
            payload = f"payload-{target.message_id}".encode() * 1024
            dest = Path(output_dir) / fname
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(payload)
            self.downloads.append((target.message_id, fname))

            if on_progress is not None:
                on_progress(
                    ProgressEvent(
                        downloaded_bytes=len(payload),
                        total_bytes=len(payload),
                        elapsed_seconds=self.delay_s,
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
                elapsed_seconds=self.delay_s,
                average_bps=len(payload) / max(self.delay_s, 1e-4),
                peak_bps=len(payload) / max(self.delay_s, 1e-4),
                is_premium=True,
            )
        finally:
            self.active -= 1


class TestBatchQueueStore:
    def test_bulk_4000_enqueue_idempotent_and_crash_recovery(self, tmp_path: Path) -> None:
        db = tmp_path / "jobs.db"
        items = [
            MediaItem(
                chat_id=100,
                message_id=i,
                file_name=f"img_{i:04d}.jpg",
                file_size=1024 * 100,
                media_type="photo",
                link_hint=f"me:{i}",
            )
            for i in range(1, 4001)
        ]

        with BatchQueueStore(db) as store:
            store.ensure_run("big4k", source="me", backend="tdlib", output_dir=tmp_path / "out")
            added = store.enqueue_media_items("big4k", items)
            assert added == 4000
            # Re-enqueuing same items is 100% idempotent.
            assert store.enqueue_media_items("big4k", items[:100]) == 0

            # Simulate crash leaving 2 items in 'running' and 1 in 'failed'.
            pending = store.list_pending("big4k")
            assert len(pending) == 4000
            store.mark_running(pending[0].item_id)
            store.mark_running(pending[1].item_id)
            store.mark_failed(pending[2].item_id, "TimeoutError: boom")

            assert store.stats("big4k").running == 2
            assert store.stats("big4k").failed == 1

            recovered = store.reset_interrupted_running("big4k")
            assert recovered == 2
            assert store.stats("big4k").running == 0
            assert store.stats("big4k").pending == 3999

            requeued = store.requeue_failed("big4k")
            assert requeued == 1
            assert store.stats("big4k").pending == 4000


class TestBatchDownloader:
    async def test_concurrent_execution_dedupe_skip_and_retries(self, tmp_path: Path) -> None:
        db = tmp_path / "batch.db"
        out_dir = tmp_path / "out"
        out_dir.mkdir()

        # Pre-create existing file for msg 1 with matching size so --skip-existing skips it.
        existing_size = len(b"payload-1" * 1024)
        (out_dir / "1_dup.bin").write_bytes(b"x" * existing_size)

        items = [
            MediaItem(1, 1, "dup.bin", existing_size, media_type="document", link_hint="me:1"),
            MediaItem(1, 2, "dup.bin", 2048, media_type="document", link_hint="me:2"),
            MediaItem(1, 3, "a.bin", 2048, media_type="document", link_hint="me:3"),
            MediaItem(1, 4, "b.bin", 2048, media_type="document", link_hint="me:4"),
            MediaItem(1, 5, "c.bin", 2048, media_type="document", link_hint="me:5"),
            MediaItem(1, 6, "d.bin", 2048, media_type="document", link_hint="me:6"),
            MediaItem(1, 7, "bad.bin", 2048, media_type="document", link_hint="me:7"),
        ]

        backend = _FakeBatchBackend(
            delay_s=0.04,
            fail_once_ids={3},  # transient reset -> retried and succeeds
            perm_fail_ids={7},  # permanent error -> marked failed without retry storm
        )
        snapshots: list[BatchProgressSnapshot] = []

        with BatchQueueStore(db) as store:
            store.ensure_run("job1", source="me", backend="mtproto", output_dir=out_dir)
            store.enqueue_media_items("job1", items)

            dl = BatchDownloader(
                backend,
                store,
                run_id="job1",
                output_dir=out_dir,
                concurrency=4,
                skip_existing=True,
                dedupe_names=False,  # auto-dedupes 'dup.bin' because count > 1!
                max_retries=2,
                on_progress=snapshots.append,
            )
            report = await dl.run()

        assert backend.max_active >= 3  # truly concurrent!
        assert report.stats.skipped == 1
        assert report.stats.completed == 5
        assert report.stats.failed == 1
        assert (out_dir / "2_dup.bin").exists()  # auto-prefixed collision-safe name
        assert (out_dir / "a.bin").exists()
        assert "me:7" in report.errors
        assert len(snapshots) >= 2

        console = Console(record=True, width=100)
        with BatchProgressDisplay(
            run_id="job1", backend="mtproto", concurrency=4, console=console
        ) as disp:
            disp(snapshots[-1])
        console.print(render_batch_run_report(report, goal_mbs=16.0))
        rendered = console.export_text()
        assert "SQLite Batch Download Summary" in rendered
        assert "--retry-failed" in rendered

    async def test_graceful_stop_checkpoints_pending_for_resume(self, tmp_path: Path) -> None:
        db = tmp_path / "pause.db"
        out_dir = tmp_path / "out"
        targets = [f"me:{i}" for i in range(1, 13)]
        backend = _FakeBatchBackend(delay_s=0.03)

        with BatchQueueStore(db) as store:
            store.ensure_run("pausejob", source="cli", backend="tdlib", output_dir=out_dir)
            store.enqueue_targets("pausejob", targets)
            dl = BatchDownloader(
                backend,
                store,
                run_id="pausejob",
                output_dir=out_dir,
                concurrency=2,
            )

            async def _stop_soon() -> None:
                await asyncio.sleep(0.05)
                dl.request_stop()

            stopper = asyncio.create_task(_stop_soon())
            report1 = await dl.run()
            await stopper

            assert report1.interrupted is True
            assert report1.stats.pending > 0
            assert report1.stats.running == 0

            # Second run resumes seamlessly and completes the rest!
            dl2 = BatchDownloader(
                backend,
                store,
                run_id="pausejob",
                output_dir=out_dir,
                concurrency=4,
            )
            report2 = await dl2.run()
            assert report2.interrupted is False
            assert report2.stats.completed == 12
            assert report2.stats.pending == 0


class TestBatchCLI:
    def test_batch_cli_chat_discovery_and_resume(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TG_API_ID", "123456")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef0123456789abcdef")
        monkeypatch.setenv("TG_DATA_DIR", str(tmp_path / "state"))

        fake = _FakeBatchBackend(
            name="tdlib",
            delay_s=0.01,
            media_items=[
                MediaItem(1, 10, "v1.mp4", 4096, media_type="video", link_hint="me:10"),
                MediaItem(1, 11, "v2.mp4", 4096, media_type="video", link_hint="me:11"),
                MediaItem(1, 12, "p1.jpg", 2048, media_type="photo", link_hint="me:12"),
            ],
        )
        monkeypatch.setattr(backends, "create_backend", lambda name, settings: fake)

        out_dir = tmp_path / "batch_out"
        res = runner.invoke(
            cli.app,
            [
                "batch",
                "--chat",
                "me",
                "--media-types",
                "video",
                "--job",
                "vids",
                "--concurrency",
                "2",
                "--backend",
                "tdlib",
                "--out",
                str(out_dir),
            ],
        )
        assert res.exit_code == 0, res.output
        assert "SQLite Batch Download Summary" in res.output
        assert (out_dir / "v1.mp4").exists()
        assert (out_dir / "v2.mp4").exists()
        assert not (out_dir / "p1.jpg").exists()
        assert fake.started == 1
        assert fake.closed == 1

    async def test_mtproto_topic_resolution_and_3seg_links(self) -> None:
        from types import SimpleNamespace

        from telegram_premium_download.backends.mtproto_backend import MtprotoBackend
        from telegram_premium_download.config import Settings
        from telegram_premium_download.protocol import parse_target

        # 3-segment topic message links parse cleanly
        t_pub = parse_target("https://t.me/my_forum/42/999")
        assert t_pub.username == "my_forum"
        assert t_pub.message_id == 999

        t_priv = parse_target("https://t.me/c/123456789/42/999")
        assert t_priv.channel_id == 123456789
        assert t_priv.message_id == 999

        class _FakeTopicClient:
            is_connected = True

            async def get_forum_topics(self, peer: Any):
                for item in (
                    SimpleNamespace(id=1, name="General"),
                    SimpleNamespace(id=42, name="4K Movies"),
                    SimpleNamespace(id=77, name="Audio Books"),
                ):
                    yield item

        b = MtprotoBackend(Settings(api_id=1, api_hash="0123456789abcdef"))
        assert await b._resolve_topic_id(_FakeTopicClient(), "my_forum", "4k movies") == 42  # type: ignore[arg-type]
        assert await b._resolve_topic_id(_FakeTopicClient(), "my_forum", "audio") == 77  # type: ignore[arg-type]
        assert await b._resolve_topic_id(_FakeTopicClient(), "my_forum", "42") == 42  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="Available topics"):
            await b._resolve_topic_id(_FakeTopicClient(), "my_forum", "nonexistent")  # type: ignore[arg-type]
