"""Core unit and CLI tests for settings, link parsing, selector, Rich UI, and `tgdl` commands."""

from __future__ import annotations

import asyncio
import errno
import logging
import re
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from rich.console import Console
from typer.testing import CliRunner

from telegram_premium_download import __version__, backends, cli
from telegram_premium_download.batch import BatchProgressSnapshot
from telegram_premium_download.config import (
    Settings,
    parse_date_timestamp,
    parse_size_bytes,
)
from telegram_premium_download.models import (
    AccountStatus,
    BenchmarkComparison,
    DownloadResult,
    DownloadTarget,
    ForumTopicInfo,
    MediaFilter,
    MediaItem,
    ProgressEvent,
)
from telegram_premium_download.progress import (
    BatchProgressDisplay,
    DownloadProgressDisplay,
    format_bytes,
    format_dc_badge,
    format_duration,
    format_speed_mbs,
    format_speed_mibs,
    render_account_status,
    render_batch_summary,
    render_benchmark_table,
    render_download_summary,
    render_dry_run_preview,
    render_media_table,
    render_qr_terminal,
    render_topics_table,
)
from telegram_premium_download.protocol import (
    MAX_TARGET_RANGE_SPAN,
    AuthPromptCallback,
    DownloaderBackend,
    ProgressCallback,
    QrCodeCallback,
    expand_target_spec,
    parse_target,
)

runner = CliRunner(env={"COLUMNS": "120"})


# ---------------------------------------------------------------------------
# Settings tests
# ---------------------------------------------------------------------------


class TestSettings:
    def test_defaults(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.chdir(tmp_path)
        for key in (
            "TG_API_ID",
            "TG_API_HASH",
            "TG_DEFAULT_BACKEND",
            "TG_MTPROTO_CONNECTIONS",
            "TG_MTPROTO_PIPELINE",
            "TG_MTPROTO_CHUNK_SIZE",
            "TG_DATA_DIR",
            "TG_DOWNLOAD_DIR",
        ):
            monkeypatch.delenv(key, raising=False)

        s = Settings(_env_file=None)
        assert s.api_id is None
        assert s.api_hash is None
        assert s.default_backend == "auto"
        assert s.tdlib_log_verbosity == 0
        assert s.tdlib_auto_restart_premium is True
        assert s.mtproto_connections == 1
        assert s.mtproto_pipeline == 32
        assert s.mtproto_chunk_size == 512 * 1024
        assert s.mtproto_rcvbuf == 4 * 1024 * 1024
        assert s.mtproto_use_media_dc is True
        assert s.mtproto_allow_cdn is True
        assert s.mtproto_obfuscated is True
        assert s.mtproto_adaptive_window is True
        assert s.mtproto_hedging is True
        assert s.mtproto_resume is True
        assert s.tdlib_dir == Path(".tgdl_data/tdlib")
        assert s.mtproto_dir == Path(".tgdl_data/mtproto")

    def test_env_file_override(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        env_file = tmp_path / ".env"
        env_file.write_text(
            "\n".join(
                [
                    "TG_API_ID=123456",
                    "TG_API_HASH=abcdef1234567890",
                    "TG_DEFAULT_BACKEND=mtproto",
                    "TG_MTPROTO_CONNECTIONS=6",
                    "TG_MTPROTO_PIPELINE=8",
                    "TG_MTPROTO_CHUNK_SIZE=524288",
                    "TG_MTPROTO_USE_MEDIA_DC=false",
                ]
            ),
            encoding="utf-8",
        )
        for key in (
            "TG_API_ID",
            "TG_API_HASH",
            "TG_DEFAULT_BACKEND",
            "TG_MTPROTO_CONNECTIONS",
            "TG_MTPROTO_PIPELINE",
            "TG_MTPROTO_CHUNK_SIZE",
            "TG_MTPROTO_USE_MEDIA_DC",
        ):
            monkeypatch.delenv(key, raising=False)
        monkeypatch.chdir(tmp_path)

        s = Settings()
        assert s.api_id == 123456
        assert s.api_hash == "abcdef1234567890"
        assert s.default_backend == "mtproto"
        assert s.mtproto_connections == 6
        assert s.mtproto_pipeline == 8
        assert s.mtproto_chunk_size == 524288
        assert s.mtproto_use_media_dc is False

    @pytest.mark.parametrize("chunk_size", [4096, 8192, 65536, 131072, 524288, 1048576])
    def test_valid_mtproto_chunk_size(self, chunk_size: int) -> None:
        s = Settings(_env_file=None, mtproto_chunk_size=chunk_size)
        assert s.mtproto_chunk_size == chunk_size

    @pytest.mark.parametrize("chunk_size", [0, -4096, 2048, 12288, 700000, 1048576 * 2])
    def test_invalid_mtproto_chunk_size(self, chunk_size: int) -> None:
        with pytest.raises(ValidationError, match="mtproto_chunk_size"):
            Settings(_env_file=None, mtproto_chunk_size=chunk_size)

    def test_require_credentials(self) -> None:
        with pytest.raises(ValueError, match="TG_API_ID"):
            Settings(_env_file=None, api_id=None, api_hash=None).require_credentials()

        with pytest.raises(ValueError, match="TG_API_HASH"):
            Settings(_env_file=None, api_id=42, api_hash="").require_credentials()

        api_id, api_hash = Settings(
            _env_file=None, api_id=42, api_hash="secret_hash"
        ).require_credentials()
        assert (api_id, api_hash) == (42, "secret_hash")


# ---------------------------------------------------------------------------
# Backend selector & fallback eligibility tests
# ---------------------------------------------------------------------------


class TestBackendSelector:
    def test_resolve_backend_plan_explicit(self, tmp_path: Path) -> None:
        settings = Settings(_env_file=None, data_dir=tmp_path / "data")
        assert backends.resolve_backend_plan("tdlib", settings) == ["tdlib"]
        assert backends.resolve_backend_plan("mtproto", settings) == ["mtproto"]
        assert backends.resolve_backend_plan("tdlib", settings, mtproto_tuned=True) == ["tdlib"]
        with pytest.raises(ValueError, match="Unknown backend choice"):
            backends.resolve_backend_plan("unknown", settings)  # type: ignore[arg-type]

    def test_resolve_backend_plan_auto_session_matrix(self, tmp_path: Path) -> None:
        # 1. Neither session exists -> mtproto primary (fastest zero-reset 1x32), tdlib fallback
        s_none = Settings(_env_file=None, data_dir=tmp_path / "none")
        assert backends.resolve_backend_plan("auto", s_none) == ["mtproto", "tdlib"]

        # 2. Only tdlib session exists -> tdlib first
        s_td = Settings(_env_file=None, data_dir=tmp_path / "td_only")
        (s_td.tdlib_dir / "db").mkdir(parents=True)
        (s_td.tdlib_dir / "db" / "td.binlog").write_bytes(b"binlog")
        assert backends.has_tdlib_session(s_td) is True
        assert backends.has_mtproto_session(s_td) is False
        assert backends.resolve_backend_plan("auto", s_td) == ["tdlib", "mtproto"]

        # 3. Only mtproto session exists -> mtproto first
        s_mt = Settings(_env_file=None, data_dir=tmp_path / "mt_only")
        s_mt.mtproto_dir.mkdir(parents=True)
        (s_mt.mtproto_dir / "tgdl_mtproto.session").write_bytes(b"sqlite")
        assert backends.has_tdlib_session(s_mt) is False
        assert backends.has_mtproto_session(s_mt) is True
        assert backends.resolve_backend_plan("auto", s_mt) == ["mtproto", "tdlib"]

        # 4. Both sessions exist -> mtproto primary, tdlib fallback
        s_both = Settings(_env_file=None, data_dir=tmp_path / "both")
        (s_both.tdlib_dir / "db").mkdir(parents=True)
        (s_both.tdlib_dir / "db" / "td.binlog").write_bytes(b"binlog")
        s_both.mtproto_dir.mkdir(parents=True)
        (s_both.mtproto_dir / "tgdl_mtproto.session").write_bytes(b"sqlite")
        assert backends.resolve_backend_plan("auto", s_both) == ["mtproto", "tdlib"]

    def test_resolve_backend_plan_auto_mtproto_tuned(self, tmp_path: Path) -> None:
        # Neither initialized -> prefer mtproto with tdlib fallback
        s_none = Settings(_env_file=None, data_dir=tmp_path / "tuned_none")
        assert backends.resolve_backend_plan("auto", s_none, mtproto_tuned=True) == [
            "mtproto",
            "tdlib",
        ]

        # Both initialized -> prefer mtproto with tdlib fallback
        s_both = Settings(_env_file=None, data_dir=tmp_path / "tuned_both")
        (s_both.tdlib_dir / "db").mkdir(parents=True)
        (s_both.tdlib_dir / "db" / "td.binlog").write_bytes(b"binlog")
        s_both.mtproto_dir.mkdir(parents=True)
        (s_both.mtproto_dir / "tgdl_mtproto.session").write_bytes(b"sqlite")
        assert backends.resolve_backend_plan("auto", s_both, mtproto_tuned=True) == [
            "mtproto",
            "tdlib",
        ]

        # Only mtproto initialized -> ["mtproto"]
        s_mt = Settings(_env_file=None, data_dir=tmp_path / "tuned_mt")
        s_mt.mtproto_dir.mkdir(parents=True)
        (s_mt.mtproto_dir / "tgdl_mtproto.session").write_bytes(b"sqlite")
        assert backends.resolve_backend_plan("auto", s_mt, mtproto_tuned=True) == ["mtproto"]

    @pytest.mark.parametrize(
        "exc",
        [
            KeyboardInterrupt(),
            asyncio.CancelledError(),
            ValueError("Invalid target"),
            FileExistsError("Destination already exists"),
            PermissionError("Permission denied"),
            OSError(errno.ENOSPC, "No space left on device"),
            RuntimeError("Message not found in chat"),
            RuntimeError("Message 42 has no downloadable media"),
            RuntimeError("Unsupported target format"),
            RuntimeError("CHANNEL_INVALID: chat not accessible"),
        ],
    )
    def test_is_fallback_eligible_error_false(self, exc: BaseException) -> None:
        assert backends.is_fallback_eligible_error(exc) is False

    @pytest.mark.parametrize(
        "exc",
        [
            TimeoutError("Request timed out"),
            ConnectionResetError("Connection lost"),
            BrokenPipeError("Broken pipe"),
            OSError(errno.ECONNRESET, "Connection reset by peer"),
            RuntimeError("Session stopped before an answer arrived"),
            RuntimeError("TDLib download stalled for 20s"),
            RuntimeError("Session is not authorized"),
        ],
    )
    def test_is_fallback_eligible_error_true(self, exc: BaseException) -> None:
        assert backends.is_fallback_eligible_error(exc) is True


# ---------------------------------------------------------------------------
# parse_target tests
# ---------------------------------------------------------------------------


class TestParseTarget:
    @pytest.mark.parametrize(
        (
            "raw",
            "expected_kind",
            "expected_chat_ref",
            "expected_msg_id",
            "expected_username",
            "expected_channel_id",
        ),
        [
            ("https://t.me/chan/42", "public_link", "chan", 42, "chan", None),
            ("t.me/chan/42?single", "public_link", "chan", 42, "chan", None),
            ("http://telegram.me/my_chan_99/7", "public_link", "my_chan_99", 7, "my_chan_99", None),
            ("https://t.me/c/123456/78", "private_link", -100123456, 78, None, 123456),
            ("t.me/c/123456/78?thread=10", "private_link", -100123456, 78, None, 123456),
            ("@chan:9", "public_link", "chan", 9, "chan", None),
            ("@chan/9", "public_link", "chan", 9, "chan", None),
            ("chan:9", "public_link", "chan", 9, "chan", None),
            ("me:15", "saved_messages", "me", 15, None, None),
            ("ME/15", "saved_messages", "me", 15, None, None),
            ("saved/22", "saved_messages", "me", 22, None, None),
            ("Saved:22", "saved_messages", "me", 22, None, None),
            ("-100123456:99", "chat_message", -100123456, 99, None, None),
            ("-100123456/99", "chat_message", -100123456, 99, None, None),
            ("987654:12", "chat_message", 987654, 12, None, None),
        ],
    )
    def test_supported_formats(
        self,
        raw: str,
        expected_kind: str,
        expected_chat_ref: str | int,
        expected_msg_id: int,
        expected_username: str | None,
        expected_channel_id: int | None,
    ) -> None:
        parsed = parse_target(f"  {raw}  ")
        assert parsed.kind == expected_kind
        assert parsed.chat_ref == expected_chat_ref
        assert parsed.message_id == expected_msg_id
        assert parsed.username == expected_username
        assert parsed.channel_id == expected_channel_id

    @pytest.mark.parametrize(
        "raw",
        [
            "",
            "   ",
            "https://example.com/chan/42",
            "t.me/ab/12",  # username too short (<4 chars)
            "t.me/c/notanid/42",
            "me:abc",
            "saved",
            "@channel_without_msg",
            "just-random-text",
        ],
    )
    def test_invalid_formats(self, raw: str) -> None:
        with pytest.raises(ValueError):
            parse_target(raw)


# ---------------------------------------------------------------------------
# progress.py tests
# ---------------------------------------------------------------------------


class TestProgressUI:
    def test_formatting_helpers(self) -> None:
        assert format_bytes(512) == "512 B"
        assert format_bytes(2048) == "2.00 KiB"
        assert format_bytes(10 * 1024 * 1024) == "10.00 MiB"
        assert format_bytes(150 * 1024 * 1024) == "150.0 MiB"
        assert format_bytes(2 * 1024 * 1024 * 1024) == "2.00 GiB"

        assert format_speed_mibs(20 * 1024 * 1024) == "20.00 MiB/s"
        assert format_speed_mbs(20_000_000) == "20.00 MB/s"

        assert format_duration(2.345) == "2.35s"
        assert format_duration(18.4) == "18.4s"
        assert format_duration(125) == "2m 05s"
        assert format_duration(3665) == "1h 01m 05s"

        assert format_dc_badge(2, True) == "DC2 media_only"
        assert format_dc_badge(2, False) == "DC2 regular"
        assert format_dc_badge(4, True, is_cdn=True) == "DC4 CDN"
        assert format_dc_badge(None, True, is_cdn=True) == "CDN"
        assert format_dc_badge(None, None, backend="tdlib", connections=8) == "TDLib 8-conn"
        assert "TDLib 8-conn" in format_dc_badge(2, True, backend="tdlib", connections=8)

    def test_render_qr_terminal(self) -> None:
        console = Console(record=True, width=100)
        qr_str = render_qr_terminal("tg://login?token=demo-token-12345", console=console)
        assert isinstance(qr_str, str)
        assert len(qr_str.splitlines()) >= 10
        exported = console.export_text()
        assert len(exported.strip()) > 0

    def test_download_progress_display(self) -> None:
        console = Console(record=True, width=140, force_terminal=False)
        with DownloadProgressDisplay(
            backend="mtproto",
            file_name="sample_4k.mp4",
            total_bytes=100 * 1024 * 1024,
            console=console,
        ) as display:
            display(
                ProgressEvent(
                    downloaded_bytes=50 * 1024 * 1024,
                    total_bytes=100 * 1024 * 1024,
                    elapsed_seconds=1.0,
                    instant_bps=50 * 1024 * 1024,
                    average_bps=50 * 1024 * 1024,
                    peak_bps=60 * 1024 * 1024,
                    active_connections=4,
                    in_flight_requests=4,
                    dc_id=2,
                    is_media_dc=True,
                    file_name="sample_4k.mp4",
                )
            )
        output = console.export_text()
        assert "sample_4k.mp4" in output
        assert "DC2 media_only" in output
        assert "4×4" in output

    def test_download_progress_display_health_telemetry(self) -> None:
        console = Console(record=True, width=220, force_terminal=False)
        with DownloadProgressDisplay(
            backend="mtproto",
            file_name="large_movie.mkv",
            total_bytes=400 * 1024 * 1024,
            console=console,
        ) as display:
            display(
                ProgressEvent(
                    downloaded_bytes=200 * 1024 * 1024,
                    total_bytes=400 * 1024 * 1024,
                    elapsed_seconds=4.0,
                    instant_bps=42 * 1024 * 1024,
                    average_bps=40 * 1024 * 1024,
                    peak_bps=51 * 1024 * 1024,
                    active_connections=4,
                    in_flight_requests=9,
                    healthy_connections=3,
                    window_limit=9,
                    dc_id=2,
                    is_media_dc=True,
                    file_name="large_movie.mkv",
                    retries=2,
                    resets=1,
                    hedged_requests=1,
                    resumed_bytes=120 * 1024 * 1024,
                    status_note="Reconnecting socket 2",
                )
            )
        output = console.export_text()
        assert "3/4×9" in output
        assert "r:2" in output
        assert "rst:1" in output
        assert "h:1" in output
        assert "+120.0 MiB resumed" in output
        assert "Reconnecting socket 2" in output

    def test_render_download_summary_pass_and_below(self, tmp_path: Path) -> None:
        console = Console(record=True, width=120)
        fast = DownloadResult(
            backend="tdlib",
            file_path=tmp_path / "video.mp4",
            file_name="video.mp4",
            total_bytes=200 * 1024 * 1024,
            elapsed_seconds=4.0,
            average_bps=50 * 1024 * 1024,
            peak_bps=64 * 1024 * 1024,
            is_premium=True,
            dc_id=2,
            is_media_dc=True,
            connections=8,
            pipeline_depth=4,
            restarted_for_premium=True,
            resets=1,
            hedged_requests=3,
            hedged_wins=2,
            resumed_bytes=64 * 1024 * 1024,
            finalize_seconds=0.004,
            extra={"finalize_method": "clonefile", "fallback_from": "mtproto"},
        )
        slow = DownloadResult(
            backend="mtproto",
            file_path=tmp_path / "slow.mp4",
            file_name="slow.mp4",
            total_bytes=50 * 1024 * 1024,
            elapsed_seconds=10.0,
            average_bps=5 * 1024 * 1024,
            peak_bps=6 * 1024 * 1024,
            is_premium=False,
            dc_id=2,
            is_media_dc=False,
            connections=1,
            pipeline_depth=1,
            flood_waits=3,
        )

        console.print(render_download_summary(fast, goal_mbs=16.0))
        console.print(render_download_summary(slow, goal_mbs=16.0))
        text = console.export_text()
        assert "PASS" in text
        assert "BELOW" in text
        assert "Premium" in text
        assert "Performed automatically" in text
        assert "3 flood waits" in text
        assert "1 socket reset" in text
        assert "2/3 hedged wins" in text
        assert "64.00 MiB" in text
        assert "0.004s (clonefile)" in text
        assert "Auto-switched from mtproto" in text

    def test_render_benchmark_table(self, tmp_path: Path) -> None:
        console = Console(record=True, width=160, force_terminal=False)
        comp = BenchmarkComparison(
            target="me:42",
            results=[
                DownloadResult(
                    backend="tdlib",
                    file_path=tmp_path / "td.bin",
                    file_name="movie.mkv",
                    total_bytes=256 * 1024 * 1024,
                    elapsed_seconds=5.0,
                    average_bps=51.2 * 1024 * 1024,
                    peak_bps=65.0 * 1024 * 1024,
                    is_premium=True,
                    dc_id=2,
                    is_media_dc=True,
                    connections=8,
                    pipeline_depth=4,
                    finalize_seconds=0.002,
                    extra={"finalize_method": "clonefile"},
                ),
                DownloadResult(
                    backend="mtproto",
                    file_path=tmp_path / "mt.bin",
                    file_name="movie.mkv",
                    total_bytes=256 * 1024 * 1024,
                    elapsed_seconds=6.4,
                    average_bps=40.0 * 1024 * 1024,
                    peak_bps=48.0 * 1024 * 1024,
                    is_premium=True,
                    dc_id=2,
                    is_media_dc=True,
                    connections=4,
                    pipeline_depth=4,
                    resets=1,
                    hedged_requests=2,
                    hedged_wins=1,
                    resumed_bytes=32 * 1024 * 1024,
                ),
            ],
            errors={"broken": "Session expired"},
        )
        console.print(render_benchmark_table(comp, goal_mbs=16.0))
        text = console.export_text()
        assert "me:42" in text
        assert "tdlib ★" in text
        assert "mtproto" in text
        assert "PASS" in text
        assert "ERROR" in text
        assert "Session expired" in text
        assert "Health / Finalize" in text
        assert "clonefile" in text
        assert "rst:1" in text
        assert "hedge:1/2" in text
        assert "32.00 MiB resumed" in text

    def test_render_batch_summary(self, tmp_path: Path) -> None:
        console = Console(record=True, width=160, force_terminal=False)
        results = [
            DownloadResult(
                backend="tdlib",
                file_path=tmp_path / "a.mp4",
                file_name="a.mp4",
                total_bytes=100 * 1024 * 1024,
                elapsed_seconds=2.5,
                average_bps=40 * 1024 * 1024,
                peak_bps=48 * 1024 * 1024,
                extra={"target": "me:10", "finalize_method": "clonefile"},
                finalize_seconds=0.001,
            ),
            DownloadResult(
                backend="mtproto",
                file_path=tmp_path / "b.mp4",
                file_name="b.mp4",
                total_bytes=50 * 1024 * 1024,
                elapsed_seconds=0.0,
                average_bps=0.0,
                peak_bps=0.0,
                extra={"target": "me:11", "skipped": True},
            ),
            DownloadResult(
                backend="mtproto",
                file_path=tmp_path / "c.mp4",
                file_name="c.mp4",
                total_bytes=80 * 1024 * 1024,
                elapsed_seconds=2.0,
                average_bps=40 * 1024 * 1024,
                peak_bps=50 * 1024 * 1024,
                extra={"target": "me:12", "fallback_from": "tdlib"},
            ),
        ]
        errors = {"me:13": "Message not found"}
        console.print(render_batch_summary(results, errors, total_elapsed=5.0, goal_mbs=16.0))
        text = console.export_text()
        assert "Batch Download Summary" in text
        assert "2 downloaded, 1 skipped, 1 failed" in text
        assert "me:10" in text
        assert "me:11" in text
        assert "SKIPPED" in text
        assert "me:12" in text
        assert "mtproto (←tdlib)" in text
        assert "me:13" in text
        assert "Message not found" in text
        assert "ERROR" in text

    def test_render_media_table_and_account_status(self) -> None:
        console = Console(record=True, width=140)
        items = [
            MediaItem(
                chat_id=100,
                message_id=42,
                file_name="test_4k.mp4",
                file_size=512 * 1024 * 1024,
                mime_type="video/mp4",
                media_type="video",
                caption="Benchmark clip",
            ),
            MediaItem(
                chat_id=100,
                message_id=99,
                file_name="archive.tar.zst",
                file_size=128 * 1024 * 1024,
                mime_type="application/zstd",
                media_type="document",
                link_hint="me:99",
            ),
        ]
        status = AccountStatus(
            backend="tdlib",
            authorized=True,
            user_id=777,
            username="alice",
            full_name="Alice Example",
            is_premium=True,
            dc_id=2,
            engine_version="TDLib 1.8.71",
            extra={"restarted_for_premium": True},
        )
        console.print(render_media_table(items))
        console.print(render_account_status(status))
        text = console.export_text()
        assert "me:42" in text
        assert "me:99" in text
        assert "test_4k.mp4" in text
        assert "512.0 MiB" in text
        assert "@alice" in text
        assert "Auto-restarted TDLib post-login" in text


# ---------------------------------------------------------------------------
# Fake backends for CLI tests
# ---------------------------------------------------------------------------


class FakeBackend:
    """In-memory fake DownloaderBackend used to test CLI commands cleanly."""

    def __init__(
        self,
        name: str,
        settings: Settings,
        *,
        speed_mbs: float = 48.0,
        fail_download: str | BaseException | None = None,
        fail_by_target: dict[str, BaseException] | None = None,
        accept_no_cache: bool = True,
    ) -> None:
        self.name = name
        self.settings = settings
        self.speed_mbs = speed_mbs
        self.fail_download = fail_download
        self.fail_by_target = fail_by_target or {}
        self.accept_no_cache = accept_no_cache
        self.started = False
        self.closed = False
        self.start_count = 0
        self.close_count = 0
        self.download_calls: list[dict[str, Any]] = []

    async def start(self) -> None:
        self.started = True
        self.start_count += 1

    async def close(self) -> None:
        self.closed = True
        self.close_count += 1

    async def authorize(
        self,
        *,
        use_qr: bool = False,
        prompt_phone: AuthPromptCallback | None = None,
        prompt_code: AuthPromptCallback | None = None,
        prompt_password: AuthPromptCallback | None = None,
        on_qr_link: QrCodeCallback | None = None,
    ) -> AccountStatus:
        if use_qr and on_qr_link is not None:
            on_qr_link("tg://login?token=fake-qr-token")
        return AccountStatus(
            backend=self.name,
            authorized=True,
            user_id=101,
            username="premium_user",
            full_name="Premium Tester",
            is_premium=True,
            dc_id=2,
            engine_version="1.8.71" if self.name == "tdlib" else "kurigram 2.2.28",
            extra={"restarted_for_premium": self.name == "tdlib"},
        )

    async def whoami(self) -> AccountStatus:
        return AccountStatus(
            backend=self.name,
            authorized=True,
            user_id=101,
            username="premium_user",
            full_name="Premium Tester",
            is_premium=True,
            dc_id=2,
            engine_version="fake-1.0",
        )

    async def list_saved_media(self, limit: int = 20) -> list[MediaItem]:
        return [
            MediaItem(
                chat_id=101,
                message_id=42,
                file_name="benchmark_1gb.mp4",
                file_size=1024 * 1024 * 1024,
                mime_type="video/mp4",
                media_type="video",
                link_hint="me:42",
            )
        ][:limit]

    async def download(
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        no_cache: bool = False,
        resume: bool = True,
    ) -> DownloadResult:
        self.download_calls.append(
            {
                "target": target,
                "output_dir": output_dir,
                "filename": filename,
                "overwrite": overwrite,
                "no_cache": no_cache,
                "resume": resume,
            }
        )
        if target.raw in self.fail_by_target:
            raise self.fail_by_target[target.raw]
        if self.fail_download is not None:
            if isinstance(self.fail_download, BaseException):
                raise self.fail_download
            raise RuntimeError(self.fail_download)

        out_name = filename or f"{self.name}_{target.message_id}.bin"
        out_path = output_dir / out_name
        if not overwrite and out_path.exists():
            raise FileExistsError(errno.EEXIST, "File exists", str(out_path))
        out_path.write_bytes(b"\x00" * 4096)

        total_bytes = 200 * 1024 * 1024
        bps = self.speed_mbs * 1_000_000
        if on_progress is not None:
            on_progress(
                ProgressEvent(
                    downloaded_bytes=total_bytes // 2,
                    total_bytes=total_bytes,
                    elapsed_seconds=2.0,
                    instant_bps=bps,
                    average_bps=bps,
                    peak_bps=bps * 1.15,
                    active_connections=8
                    if self.name == "tdlib"
                    else self.settings.mtproto_connections,
                    in_flight_requests=4
                    if self.name == "tdlib"
                    else self.settings.mtproto_pipeline,
                    dc_id=2,
                    is_media_dc=self.settings.mtproto_use_media_dc,
                    file_name=out_name,
                )
            )
            on_progress(
                ProgressEvent(
                    downloaded_bytes=total_bytes,
                    total_bytes=total_bytes,
                    elapsed_seconds=total_bytes / bps,
                    instant_bps=bps,
                    average_bps=bps,
                    peak_bps=bps * 1.15,
                    active_connections=8
                    if self.name == "tdlib"
                    else self.settings.mtproto_connections,
                    in_flight_requests=4
                    if self.name == "tdlib"
                    else self.settings.mtproto_pipeline,
                    dc_id=2,
                    is_media_dc=self.settings.mtproto_use_media_dc,
                    file_name=out_name,
                )
            )

        return DownloadResult(
            backend=self.name,
            file_path=out_path,
            file_name=out_name,
            total_bytes=total_bytes,
            elapsed_seconds=total_bytes / bps,
            average_bps=bps,
            peak_bps=bps * 1.15,
            is_premium=True,
            dc_id=2,
            is_media_dc=self.settings.mtproto_use_media_dc,
            connections=8 if self.name == "tdlib" else self.settings.mtproto_connections,
            pipeline_depth=4 if self.name == "tdlib" else self.settings.mtproto_pipeline,
            chunk_size=self.settings.mtproto_chunk_size if self.name == "mtproto" else 512 * 1024,
        )


class StrictProtocolBackend(FakeBackend):
    """Fake backend whose `download` signature matches protocol.py strictly (no `no_cache`/`resume`)."""

    async def download(  # type: ignore[override]
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
    ) -> DownloadResult:
        return await super().download(
            target,
            output_dir,
            filename=filename,
            on_progress=on_progress,
            overwrite=overwrite,
            no_cache=False,
            resume=True,
        )


# ---------------------------------------------------------------------------
# CLI tests via typer.testing.CliRunner
# ---------------------------------------------------------------------------


class TestCLI:
    def test_help_and_version(self) -> None:
        help_res = runner.invoke(cli.app, ["--help"])
        assert help_res.exit_code == 0
        for cmd in ("doctor", "auth", "whoami", "list", "download", "bench"):
            assert cmd in help_res.output

        ver_res = runner.invoke(cli.app, ["--version"])
        assert ver_res.exit_code == 0
        assert __version__ in ver_res.output

    def test_suppress_noisy_backend_logs_restores_levels(self) -> None:
        tcp_log = logging.getLogger("pyrogram.connection.transport.tcp.tcp")
        sess_log = logging.getLogger("pyrogram.session.session")
        conn_log = logging.getLogger("pyrogram.connection.connection")

        orig_levels = (tcp_log.level, sess_log.level, conn_log.level)
        try:
            tcp_log.setLevel(logging.INFO)
            sess_log.setLevel(logging.WARNING)
            conn_log.setLevel(logging.DEBUG)

            with cli._suppress_noisy_backend_logs():
                assert tcp_log.level == logging.CRITICAL
                assert sess_log.level == logging.CRITICAL
                assert conn_log.level == logging.CRITICAL

            assert tcp_log.level == logging.INFO
            assert sess_log.level == logging.WARNING
            assert conn_log.level == logging.DEBUG

            # Also restores levels if an exception occurs inside the block
            with pytest.raises(RuntimeError, match="boom"):
                with cli._suppress_noisy_backend_logs():
                    assert tcp_log.level == logging.CRITICAL
                    raise RuntimeError("boom")

            assert tcp_log.level == logging.INFO
            assert sess_log.level == logging.WARNING
            assert conn_log.level == logging.DEBUG
        finally:
            tcp_log.setLevel(orig_levels[0])
            sess_log.setLevel(orig_levels[1])
            conn_log.setLevel(orig_levels[2])

    def test_doctor_real_run(self) -> None:
        res = runner.invoke(cli.app, ["doctor"])
        assert res.exit_code == 0
        out = re.sub(r"\x1b\[[0-9;]*m", "", res.output)
        assert "Python" in out
        assert "uvloop" in out
        assert re.search(r"1\.8\.\d+", out) is not None
        assert "kurigram" in out
        assert "kuricrypt" in out
        assert "MB/s" in out
        assert "8 MiB" in out
        assert "FastTCPAbridgedO" in out
        assert "Resume" in out
        assert "APFS" in out or "os.link" in out

    def test_download_missing_credentials_fails_cleanly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("TG_API_ID", raising=False)
        monkeypatch.delenv("TG_API_HASH", raising=False)

        res = runner.invoke(cli.app, ["download", "me:42"])
        assert res.exit_code == 1
        assert "TG_API_ID" in res.output
        assert ".env" in res.output

    def test_download_invalid_target_fails_cleanly(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        res = runner.invoke(cli.app, ["download", "not-a-valid-link"])
        assert res.exit_code == 2
        assert "Invalid target" in res.output

    def test_download_no_targets_fails_cleanly(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        res = runner.invoke(cli.app, ["download"])
        assert res.exit_code == 2
        assert "No download targets" in res.output

    def test_auth_whoami_list_mocked(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(name, settings)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        auth_res = runner.invoke(cli.app, ["auth", "--backend", "tdlib", "--qr"])
        assert auth_res.exit_code == 0
        assert "Telegram QR Login" in auth_res.output
        assert "automatic post-login Premium restart" in auth_res.output
        assert created[-1].closed is True

        whoami_res = runner.invoke(cli.app, ["whoami", "--backend", "tdlib"])
        assert whoami_res.exit_code == 0
        assert "@premium_user" in whoami_res.output
        assert "Premium" in whoami_res.output
        assert created[-1].closed is True

        list_res = runner.invoke(cli.app, ["list", "--backend", "tdlib", "--limit", "5"])
        assert list_res.exit_code == 0
        assert "me:42" in list_res.output
        assert "benchmark_1gb.mp4" in list_res.output
        assert created[-1].closed is True

    def test_download_mocked_with_no_cache_and_strict_protocol(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(name, settings, speed_mbs=52.0)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        out_dir = tmp_path / "dl"
        res = runner.invoke(
            cli.app,
            [
                "download",
                "https://t.me/chan/42",
                "--backend",
                "mtproto",
                "--out",
                str(out_dir),
                "--filename",
                "custom.mp4",
                "--connections",
                "6",
                "--pipeline",
                "8",
                "--chunk-kb",
                "512",
                "--no-cache",
                "--no-obfuscated",
                "--no-hedging",
                "--no-adaptive",
            ],
        )
        assert res.exit_code == 0, res.output
        assert "PASS" in res.output
        assert "52.00 MB/s" in res.output
        assert (out_dir / "custom.mp4").exists()

        inst = created[-1]
        assert inst.started is True
        assert inst.closed is True
        assert inst.settings.mtproto_connections == 6
        assert inst.settings.mtproto_pipeline == 8
        assert inst.settings.mtproto_chunk_size == 512 * 1024
        assert inst.settings.mtproto_obfuscated is False
        assert inst.settings.mtproto_hedging is False
        assert inst.settings.mtproto_adaptive_window is False
        assert inst.download_calls[0]["no_cache"] is True
        assert inst.download_calls[0]["resume"] is False

        # Verify --no-resume passes resume=False explicitly
        res_no_resume = runner.invoke(
            cli.app,
            ["download", "me:15", "--backend", "mtproto", "--out", str(out_dir), "--no-resume"],
        )
        assert res_no_resume.exit_code == 0, res_no_resume.output
        assert created[-1].download_calls[0]["resume"] is False

        # Verify strict-protocol backend without `no_cache`/`resume` kwargs also works cleanly
        def strict_factory(name: str, settings: Settings) -> DownloaderBackend:
            return StrictProtocolBackend(name, settings, speed_mbs=40.0)

        monkeypatch.setattr(backends, "create_backend", strict_factory)
        res2 = runner.invoke(
            cli.app,
            ["download", "me:15", "--backend", "tdlib", "--out", str(out_dir), "--no-cache"],
        )
        assert res2.exit_code == 0, res2.output
        assert "PASS" in res2.output

    def test_download_auto_fallback_on_transient_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            if name == "mtproto":
                inst = FakeBackend(name, settings, fail_download=TimeoutError("MTProto stalled"))
            else:
                inst = FakeBackend(name, settings, speed_mbs=45.0)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        res = runner.invoke(
            cli.app,
            ["download", "me:42", "--backend", "auto", "--out", str(tmp_path / "out")],
        )
        assert res.exit_code == 0, res.output
        assert [b.name for b in created] == ["mtproto", "tdlib"]
        assert all(b.closed for b in created)
        assert "falling back to 'tdlib'" in res.output
        assert "Auto-switched from mtproto" in res.output
        assert "PASS" in res.output

    def test_download_auto_no_fallback_on_permanent_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(name, settings, fail_download=ValueError("Message not found"))
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        res = runner.invoke(
            cli.app,
            ["download", "me:42", "--backend", "auto", "--out", str(tmp_path / "out")],
        )
        assert res.exit_code == 1
        assert [b.name for b in created] == ["mtproto"]
        assert created[0].closed is True
        assert "falling back" not in res.output
        assert "Message not found" in res.output

    def test_download_auto_prefers_mtproto_when_tuned(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(name, settings, speed_mbs=51.0)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        res = runner.invoke(
            cli.app,
            [
                "download",
                "me:42",
                "--backend",
                "auto",
                "--connections",
                "6",
                "--out",
                str(tmp_path / "out"),
            ],
        )
        assert res.exit_code == 0, res.output
        assert [b.name for b in created] == ["mtproto"]
        assert created[0].settings.mtproto_connections == 6

    def test_download_batch_reuses_single_warm_backend_and_from_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        targets_file = tmp_path / "targets.txt"
        targets_file.write_text(
            "\n".join(
                [
                    "# Batch list",
                    "",
                    "me:101",
                    "me:102",
                    "me:101",  # duplicate should be deduplicated
                    "  https://t.me/chan/103  ",
                ]
            ),
            encoding="utf-8",
        )

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(name, settings, speed_mbs=42.0)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        out_dir = tmp_path / "batch_out"
        res = runner.invoke(
            cli.app,
            [
                "download",
                "me:100",
                "--from-file",
                str(targets_file),
                "--backend",
                "tdlib",
                "--out",
                str(out_dir),
            ],
        )
        assert res.exit_code == 0, res.output
        assert len(created) == 1
        eng = created[0]
        assert eng.start_count == 1
        assert eng.close_count == 1
        assert [c["target"].raw for c in eng.download_calls] == [
            "me:100",
            "me:101",
            "me:102",
            "https://t.me/chan/103",
        ]
        assert "Batch Download Summary" in res.output
        assert "4 downloaded" in res.output

        # --filename is rejected when multiple targets are given
        res_bad = runner.invoke(
            cli.app,
            ["download", "me:100", "me:101", "--filename", "single.mp4"],
        )
        assert res_bad.exit_code == 2
        assert "--filename" in res_bad.output

    def test_download_batch_continue_on_error_and_fail_fast(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        # 1. With --continue-on-error: downloads me:1 and me:3 even though me:2 fails
        created_continue: list[FakeBackend] = []

        def factory_continue(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(
                name,
                settings,
                fail_by_target={"me:2": ValueError("Message not found")},
            )
            created_continue.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", factory_continue)
        res_cont = runner.invoke(
            cli.app,
            [
                "download",
                "me:1",
                "me:2",
                "me:3",
                "--backend",
                "tdlib",
                "--out",
                str(tmp_path / "cont"),
                "--continue-on-error",
            ],
        )
        assert res_cont.exit_code == 1
        assert len(created_continue) == 1
        assert [c["target"].raw for c in created_continue[0].download_calls] == [
            "me:1",
            "me:2",
            "me:3",
        ]
        assert "2 downloaded, 1 failed" in res_cont.output
        assert "Message not found" in res_cont.output

        # 2. Without --continue-on-error (fail-fast): stops after me:2 fails
        created_ff: list[FakeBackend] = []

        def factory_ff(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(
                name,
                settings,
                fail_by_target={"me:2": ValueError("Message not found")},
            )
            created_ff.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", factory_ff)
        res_ff = runner.invoke(
            cli.app,
            [
                "download",
                "me:1",
                "me:2",
                "me:3",
                "--backend",
                "tdlib",
                "--out",
                str(tmp_path / "ff"),
            ],
        )
        assert res_ff.exit_code == 1
        assert [c["target"].raw for c in created_ff[0].download_calls] == ["me:1", "me:2"]
        assert "1 downloaded, 1 failed" in res_ff.output

    def test_download_skip_existing_single_and_batch(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        out_dir = tmp_path / "skip_out"
        out_dir.mkdir()
        existing_single = out_dir / "already.mp4"
        existing_single.write_bytes(b"existing-data")

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = FakeBackend(name, settings, speed_mbs=40.0)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        # Single-target skip via --filename + --skip-existing (doesn't even invoke download)
        res_single = runner.invoke(
            cli.app,
            [
                "download",
                "me:42",
                "--backend",
                "tdlib",
                "--out",
                str(out_dir),
                "--filename",
                "already.mp4",
                "--skip-existing",
            ],
        )
        assert res_single.exit_code == 0, res_single.output
        assert "Skipped existing file" in res_single.output
        assert len(created) == 0

        # Batch mode: pre-create mtproto_10.bin so overwrite=False raises FileExistsError -> SKIPPED
        (out_dir / "mtproto_10.bin").write_bytes(b"cached")
        res_batch = runner.invoke(
            cli.app,
            [
                "download",
                "me:10",
                "me:11",
                "--backend",
                "auto",
                "--out",
                str(out_dir),
                "--skip-existing",
            ],
        )
        assert res_batch.exit_code == 0, res_batch.output
        # Should NOT fall back to tdlib on FileExistsError!
        assert [b.name for b in created] == ["mtproto"]
        assert all(c["overwrite"] is False for c in created[0].download_calls)
        assert "1 downloaded, 1 skipped" in res_batch.output
        assert "SKIPPED" in res_batch.output

    def test_bench_mocked_cleanup_keep_and_ab_flags(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        created: list[FakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            speed = 64.0 if name == "tdlib" else 44.0
            inst = FakeBackend(name, settings, speed_mbs=speed)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        # Default bench (no --keep): temp files removed after benchmark, no_cache=True & resume=False
        bench_out = tmp_path / "bench_clean"
        res = runner.invoke(
            cli.app,
            [
                "bench",
                "me:42",
                "--backends",
                "tdlib,mtproto",
                "--out",
                str(bench_out),
                "--no-obfuscated",
                "--no-hedging",
                "--no-adaptive",
            ],
        )
        assert res.exit_code == 0, res.output
        assert "Benchmark Comparison" in res.output
        assert "tdlib ★" in res.output
        assert "mtproto" in res.output
        assert "PASS" in res.output
        assert len(created) == 2
        assert all(b.closed for b in created)
        assert all(b.download_calls[0]["no_cache"] is True for b in created)
        assert all(b.download_calls[0]["resume"] is False for b in created)
        assert created[1].settings.mtproto_obfuscated is False
        assert created[1].settings.mtproto_hedging is False
        assert created[1].settings.mtproto_adaptive_window is False
        assert created[1].settings.mtproto_resume is False
        assert not (bench_out / "tdlib" / "tdlib_42.bin").exists()
        assert not (bench_out / "mtproto" / "mtproto_42.bin").exists()

        # Bench with --keep preserves files
        bench_keep = tmp_path / "bench_keep"
        res_keep = runner.invoke(
            cli.app,
            ["bench", "me:42", "--backends", "tdlib,mtproto", "--out", str(bench_keep), "--keep"],
        )
        assert res_keep.exit_code == 0, res_keep.output
        assert (bench_keep / "tdlib" / "tdlib_42.bin").exists()
        assert (bench_keep / "mtproto" / "mtproto_42.bin").exists()

    def test_bench_partial_backend_failure_still_renders_table(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            if name == "mtproto":
                return FakeBackend(name, settings, fail_download="Not authorized")
            return FakeBackend(name, settings, speed_mbs=55.0)

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        res = runner.invoke(
            cli.app,
            ["bench", "me:42", "--backends", "tdlib,mtproto", "--out", str(tmp_path / "b")],
        )
        assert res.exit_code == 0, res.output
        assert "tdlib" in res.output
        assert "PASS" in res.output
        assert "ERROR" in res.output
        assert "Not authorized" in res.output


# ---------------------------------------------------------------------------
# v0.4.0 parsers, MediaFilter, Rich UI, topics, concurrent download & batch tests
# ---------------------------------------------------------------------------


class TestParsersAndMediaFilter:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("0", 0),
            ("512", 512),
            ("512B", 512),
            ("1K", 1024),
            ("1KB", 1_000),
            ("1KiB", 1024),
            ("10MB", 10_000_000),
            ("10M", 10 * 1024**2),
            ("10MiB", 10 * 1024**2),
            ("1.5GiB", int(1.5 * 1024**3)),
            ("2GB", 2_000_000_000),
            ("  2.5 tb  ", int(2.5 * 1_000_000_000_000)),
            ("1TiB", 1024**4),
        ],
    )
    def test_parse_size_bytes_valid(self, raw: str, expected: int) -> None:
        assert parse_size_bytes(raw) == expected

    @pytest.mark.parametrize("raw", ["", "   ", "-5MB", "abc", "10XB", "MB"])
    def test_parse_size_bytes_invalid(self, raw: str) -> None:
        with pytest.raises(ValueError):
            parse_size_bytes(raw)

    def test_parse_date_timestamp_valid_and_invalid(self) -> None:
        ts_date = parse_date_timestamp("2026-01-15")
        ts_z = parse_date_timestamp("2026-01-15T00:00:00Z")
        ts_offset = parse_date_timestamp("2026-01-15T02:00:00+02:00")
        assert ts_date == ts_z == ts_offset

        with pytest.raises(ValueError):
            parse_date_timestamp("not-a-date")
        with pytest.raises(ValueError):
            parse_date_timestamp("2026-13-45")

    def test_expand_target_spec_ranges_and_single(self) -> None:
        single = expand_target_spec("me:42")
        assert [t.raw for t in single] == ["me:42"]

        pub = expand_target_spec("https://t.me/chan/100-102")
        assert [t.raw for t in pub] == [
            "https://t.me/chan/100",
            "https://t.me/chan/101",
            "https://t.me/chan/102",
        ]
        assert all(t.username == "chan" for t in pub)

        topic_range = expand_target_spec("https://t.me/chan/42/10-11")
        assert [t.message_id for t in topic_range] == [10, 11]

        priv = expand_target_spec("https://t.me/c/123456/5-7")
        assert [(t.chat_ref, t.message_id) for t in priv] == [
            (-100123456, 5),
            (-100123456, 6),
            (-100123456, 7),
        ]

        at_rev = expand_target_spec("@chan:12-10")
        assert [t.message_id for t in at_rev] == [10, 11, 12]

        me_same = expand_target_spec("me:50-50")
        assert [t.raw for t in me_same] == ["me:50"]

        num_range = expand_target_spec("-100123456:8-9")
        assert [t.message_id for t in num_range] == [8, 9]

        with pytest.raises(ValueError, match="spans"):
            expand_target_spec(f"me:1-{MAX_TARGET_RANGE_SPAN + 5}")

        with pytest.raises(ValueError):
            expand_target_spec("invalid-prefix/1-5")

    def test_media_filter_predicates(self) -> None:
        ts_jan = parse_date_timestamp("2026-01-10")
        ts_mar = parse_date_timestamp("2026-03-10")

        video_ok = MediaItem(
            chat_id=-1001,
            message_id=1,
            file_name="Episode_01_4K.mp4",
            file_size=50_000_000,
            media_type="video",
            caption="Season 1 HDR release",
            date=ts_mar,
            source_label="chan_a",
        )
        sample_vid = MediaItem(
            chat_id=-1001,
            message_id=2,
            file_name="sample_preview.mp4",
            file_size=50_000_000,
            media_type="video",
            caption="Preview",
            date=ts_mar,
            source_label="chan_a",
        )
        small_vid = MediaItem(
            chat_id=-1001,
            message_id=3,
            file_name="tiny_4k.mp4",
            file_size=1_000_000,
            media_type="video",
            date=ts_mar,
            source_label="chan_a",
        )
        old_vid = MediaItem(
            chat_id=-1001,
            message_id=4,
            file_name="old_4k.mp4",
            file_size=50_000_000,
            media_type="video",
            date=ts_jan,
            source_label="chan_a",
        )
        photo_item = MediaItem(
            chat_id=-1001,
            message_id=5,
            file_name="poster_4k.jpg",
            file_size=50_000_000,
            media_type="photo",
            date=ts_mar,
            source_label="chan_a",
        )

        assert MediaFilter().is_active is False

        flt = MediaFilter(
            media_types={"video"},
            include_globs=["*.mp4", "*.mkv"],
            exclude_globs=["*sample*"],
            min_size=parse_size_bytes("10MB"),
            max_size=parse_size_bytes("100MB"),
            match_text="hdr",
            after=parse_date_timestamp("2026-02-01"),
            before=parse_date_timestamp("2026-04-01"),
        )
        assert flt.is_active is True
        assert flt.matches(video_ok) is True
        assert flt.matches(sample_vid) is False
        assert flt.matches(small_vid) is False
        assert flt.matches(old_vid) is False
        assert flt.matches(photo_item) is False


class TestUpgradedProgressUI:
    def test_render_topics_table(self) -> None:
        console = Console(record=True, width=140)
        topics = [
            ForumTopicInfo(id=42, name="4K Movies", is_pinned=True, is_closed=False),
            ForumTopicInfo(id=99, name="Archived", is_pinned=False, is_closed=True),
            ForumTopicInfo(id=101, name="General", is_pinned=False, is_closed=False),
        ]
        console.print(render_topics_table("@forum_chat", topics))
        text = console.export_text()
        assert "@forum_chat" in text
        assert "42" in text
        assert "4K Movies" in text
        assert "Pinned" in text
        assert "Closed" in text
        assert "--topic 42" in text
        assert '--topic "4K Movies"' in text

    def test_render_dry_run_preview_with_sources_and_truncation(self) -> None:
        console = Console(record=True, width=160)
        ts = parse_date_timestamp("2026-03-15")
        items = [
            MediaItem(
                chat_id=-1001,
                message_id=10,
                file_name="movie_1.mp4",
                file_size=50 * 1024 * 1024,
                media_type="video",
                link_hint="@chan_a:10",
                source_label="chan_a",
                date=ts,
            ),
            MediaItem(
                chat_id=-1002,
                message_id=20,
                file_name="movie_2.mkv",
                file_size=100 * 1024 * 1024,
                media_type="video",
                link_hint="@chan_b:20",
                source_label="chan_b/Movies",
                date=ts,
            ),
            MediaItem(
                chat_id=-1002,
                message_id=21,
                file_name="movie_3.mkv",
                file_size=25 * 1024 * 1024,
                media_type="video",
                link_hint="@chan_b:21",
                source_label="chan_b/Movies",
                date=ts,
            ),
        ]
        console.print(render_dry_run_preview(items, max_rows=2))
        text = " ".join(console.export_text().split())
        assert "3 matched files" in text
        assert "175.0 MiB" in text
        assert "chan_a: 1" in text
        assert "chan_b/Movies: 2" in text
        assert "Showing first 2 of 3 files" in text
        assert "movie_1.mp4" in text
        assert "movie_2.mkv" in text
        assert "movie_3.mkv" not in text
        assert "2026-03-15" in text

    def test_batch_progress_display_shows_active_filenames(self) -> None:
        console = Console(record=True, width=220, force_terminal=False)
        with BatchProgressDisplay(
            run_id="demo",
            backend="mtproto",
            concurrency=4,
            console=console,
        ) as display:
            snap = BatchProgressSnapshot(
                run_id="demo",
                total_files=10,
                completed_files=3,
                skipped_files=0,
                failed_files=0,
                in_flight_files=4,
                session_downloaded_bytes=120 * 1024 * 1024,
                total_known_bytes=500 * 1024 * 1024,
                elapsed_seconds=2.0,
                instant_bps=60_000_000.0,
                average_bps=60_000_000.0,
                peak_bps=65 * 1024 * 1024,
                active_items={
                    "me:1": ProgressEvent(
                        downloaded_bytes=10,
                        total_bytes=100,
                        elapsed_seconds=1.0,
                        instant_bps=10.0,
                        average_bps=10.0,
                        peak_bps=10.0,
                        file_name="alpha.mp4",
                    ),
                    "me:2": ProgressEvent(
                        downloaded_bytes=20,
                        total_bytes=100,
                        elapsed_seconds=1.0,
                        instant_bps=10.0,
                        average_bps=10.0,
                        peak_bps=10.0,
                        file_name="beta.mkv",
                    ),
                    "me:3": ProgressEvent(
                        downloaded_bytes=30,
                        total_bytes=100,
                        elapsed_seconds=1.0,
                        instant_bps=10.0,
                        average_bps=10.0,
                        peak_bps=10.0,
                        file_name="gamma.zip",
                    ),
                    "me:4": ProgressEvent(
                        downloaded_bytes=40,
                        total_bytes=100,
                        elapsed_seconds=1.0,
                        instant_bps=10.0,
                        average_bps=10.0,
                        peak_bps=10.0,
                        file_name="delta.bin",
                    ),
                },
            )
            display(snap)
        text = console.export_text()
        assert "alpha.mp4" in text
        assert "beta.mkv" in text
        assert "gamma.zip" in text
        assert "+1" in text


class RichFakeBackend(FakeBackend):
    """Extended FakeBackend supporting topics, albums, chat media discovery, and concurrency tracking."""

    def __init__(
        self,
        name: str,
        settings: Settings,
        *,
        topics_by_chat: dict[str, list[ForumTopicInfo]] | None = None,
        albums_by_raw: dict[str, list[DownloadTarget]] | None = None,
        media_by_chat: dict[tuple[str, str | None], list[MediaItem]] | None = None,
        download_delay: float = 0.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(name, settings, **kwargs)
        self.topics_by_chat = topics_by_chat or {}
        self.albums_by_raw = albums_by_raw or {}
        self.media_by_chat = media_by_chat or {}
        self.download_delay = download_delay
        self.current_inflight = 0
        self.max_inflight = 0
        self.list_chat_calls: list[dict[str, Any]] = []
        self.expand_calls: list[str] = []

    async def list_forum_topics(self, chat_ref: str | int) -> list[ForumTopicInfo]:
        return list(self.topics_by_chat.get(str(chat_ref), []))

    async def expand_media_group(self, target: DownloadTarget) -> list[DownloadTarget]:
        self.expand_calls.append(target.raw)
        return list(self.albums_by_raw.get(target.raw, [target]))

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
        on_page: Any = None,
    ) -> list[MediaItem]:
        self.list_chat_calls.append(
            {
                "chat_ref": chat_ref,
                "topic": topic,
                "min_id": min_id,
                "max_id": max_id,
                "limit": limit,
                "media_types": media_types,
                "media_filter": media_filter,
                "has_on_page": on_page is not None,
            }
        )
        key = (str(chat_ref), str(topic) if topic is not None else None)
        items = list(self.media_by_chat.get(key, []))
        matched: list[MediaItem] = []
        for item in items:
            if media_types and item.media_type.lower() not in media_types:
                continue
            if media_filter is not None and not media_filter.matches(item):
                continue
            matched.append(item)
            if limit is not None and len(matched) >= limit:
                break
        if on_page is not None and matched:
            on_page(matched)
        return matched

    async def download(
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        no_cache: bool = False,
        resume: bool = True,
    ) -> DownloadResult:
        self.current_inflight += 1
        self.max_inflight = max(self.max_inflight, self.current_inflight)
        try:
            if self.download_delay > 0:
                await asyncio.sleep(self.download_delay)
            return await super().download(
                target,
                output_dir,
                filename=filename,
                on_progress=on_progress,
                overwrite=overwrite,
                no_cache=no_cache,
                resume=resume,
            )
        finally:
            self.current_inflight -= 1


class TestUpgradedCLI:
    def test_help_lists_topics_command(self) -> None:
        res = runner.invoke(cli.app, ["--help"])
        assert res.exit_code == 0
        assert "topics" in res.output

    def test_doctor_shows_config_source_and_resolved_data_dir(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        (tmp_path / ".env").write_text(
            "TG_API_ID=12345\nTG_API_HASH=0123456789abcdef\n", encoding="utf-8"
        )
        monkeypatch.delenv("TG_API_ID", raising=False)
        monkeypatch.delenv("TG_API_HASH", raising=False)
        monkeypatch.setattr(cli, "USER_CONFIG_ENV", tmp_path / "nonexistent_xdg" / ".env")

        res = runner.invoke(cli.app, ["doctor"])
        assert res.exit_code == 0, res.output
        flat = " ".join(res.output.split())
        compact = "".join(ch for ch in res.output if ch not in " \n\r│┃")
        assert "source=./.env" in flat
        assert "data_dir=" in flat
        assert str((tmp_path / ".tgdl_data").resolve()) in compact

    def test_topics_command_renders_table_and_handles_empty(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        topics_map = {
            "@my_forum": [
                ForumTopicInfo(id=7, name="Movies", is_pinned=True),
                ForumTopicInfo(id=12, name="Old Releases", is_closed=True),
            ]
        }

        created: list[RichFakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = RichFakeBackend(name, settings, topics_by_chat=topics_map)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        res = runner.invoke(cli.app, ["topics", "@my_forum", "--backend", "mtproto"])
        assert res.exit_code == 0, res.output
        assert "Movies" in res.output
        assert "Pinned" in res.output
        assert "Closed" in res.output
        assert "--topic 7" in res.output
        assert created[-1].closed is True

        res_empty = runner.invoke(cli.app, ["topics", "@empty_forum", "--backend", "mtproto"])
        assert res_empty.exit_code == 0, res_empty.output
        assert "No forum topics found" in res_empty.output

    def test_download_range_album_concurrency_dry_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        # 1. Pure offline range dry-run (no backend instantiated)
        created: list[RichFakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = RichFakeBackend(
                name,
                settings,
                albums_by_raw={
                    "@chan:10": [parse_target("@chan:10"), parse_target("@chan:101")],
                    "@chan:11": [parse_target("@chan:11")],
                    "@chan:12": [parse_target("@chan:12"), parse_target("@chan:121")],
                },
                download_delay=0.04,
            )
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        res_offline_dry = runner.invoke(cli.app, ["download", "@chan:10-12", "--dry-run"])
        assert res_offline_dry.exit_code == 0, res_offline_dry.output
        assert "3 targets" in res_offline_dry.output
        assert "@chan:10" in res_offline_dry.output
        assert "@chan:12" in res_offline_dry.output
        assert len(created) == 0

        # 2. --concurrency 4 --album --dry-run with range expands albums without downloading
        res_album_dry = runner.invoke(
            cli.app,
            [
                "download",
                "@chan:10-12",
                "--concurrency",
                "4",
                "--album",
                "--dry-run",
                "--backend",
                "mtproto",
            ],
        )
        assert res_album_dry.exit_code == 0, res_album_dry.output
        assert "5 targets" in res_album_dry.output
        assert "@chan:101" in res_album_dry.output
        assert "@chan:121" in res_album_dry.output
        assert len(created) == 1
        assert created[0].expand_calls == ["@chan:10", "@chan:11", "@chan:12"]
        assert created[0].download_calls == []
        assert created[0].closed is True

        # 3. Actual concurrent download with range + --album + --concurrency 4
        out_dir = tmp_path / "conc_out"
        res_conc = runner.invoke(
            cli.app,
            [
                "download",
                "@chan:10-12",
                "--concurrency",
                "4",
                "--album",
                "--backend",
                "mtproto",
                "--out",
                str(out_dir),
            ],
        )
        assert res_conc.exit_code == 0, res_conc.output
        eng = created[-1]
        assert eng.start_count == 1
        assert eng.close_count == 1
        assert len(eng.download_calls) == 5
        assert eng.max_inflight >= 2  # truly ran concurrently!
        assert "5 downloaded" in res_conc.output

    def test_download_concurrent_failover_skip_and_continue_on_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        out_dir = tmp_path / "conc_auto"
        out_dir.mkdir()
        (out_dir / "mtproto_1.bin").write_bytes(b"already-here")

        created: list[RichFakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            if name == "mtproto":
                inst = RichFakeBackend(
                    name,
                    settings,
                    fail_by_target={
                        "me:2": TimeoutError("transient stall"),
                        "me:3": ValueError("Message not found"),
                    },
                    download_delay=0.01,
                )
            else:
                inst = RichFakeBackend(name, settings, speed_mbs=46.0, download_delay=0.01)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        res = runner.invoke(
            cli.app,
            [
                "download",
                "me:1-4",
                "--concurrency",
                "4",
                "--backend",
                "auto",
                "--out",
                str(out_dir),
                "--skip-existing",
                "--continue-on-error",
            ],
        )
        assert res.exit_code == 1, res.output
        assert [b.name for b in created] == ["mtproto", "tdlib"]
        assert all(b.closed for b in created)
        flat = " ".join(res.output.split())
        # me:1 skipped, me:2 failed over to tdlib, me:3 permanent error, me:4 downloaded on mtproto
        assert "2 downloaded, 1 skipped, 1 failed" in flat
        assert "tdlib (←mtproto)" in flat
        assert "Message" in flat and "not" in flat and "found" in flat

    def test_batch_multi_chat_filters_by_chat_and_dry_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        ts_ok = parse_date_timestamp("2026-03-01")
        ts_old = parse_date_timestamp("2025-01-01")
        media_map: dict[tuple[str, str | None], list[MediaItem]] = {
            ("@chan_a", None): [
                MediaItem(
                    chat_id=-1001,
                    message_id=10,
                    file_name="clip_4k.mp4",
                    file_size=25_000_000,
                    media_type="video",
                    link_hint="@chan_a:10",
                    source_label="chan_a",
                    date=ts_ok,
                ),
                MediaItem(
                    chat_id=-1001,
                    message_id=11,
                    file_name="sample_4k.mp4",
                    file_size=25_000_000,
                    media_type="video",
                    link_hint="@chan_a:11",
                    source_label="chan_a",
                    date=ts_ok,
                ),
                MediaItem(
                    chat_id=-1001,
                    message_id=12,
                    file_name="small.mp4",
                    file_size=2_000_000,
                    media_type="video",
                    link_hint="@chan_a:12",
                    source_label="chan_a",
                    date=ts_ok,
                ),
            ],
            ("@chan_b", None): [
                MediaItem(
                    chat_id=-1002,
                    message_id=20,
                    file_name="movie_4k.mp4",
                    file_size=80_000_000,
                    media_type="video",
                    link_hint="@chan_b:20",
                    source_label="chan_b",
                    date=ts_ok,
                ),
                MediaItem(
                    chat_id=-1002,
                    message_id=21,
                    file_name="archive_4k.mp4",
                    file_size=80_000_000,
                    media_type="video",
                    link_hint="@chan_b:21",
                    source_label="chan_b",
                    date=ts_old,
                ),
            ],
        }

        created: list[RichFakeBackend] = []

        def fake_factory(name: str, settings: Settings) -> DownloaderBackend:
            inst = RichFakeBackend(name, settings, media_by_chat=media_map)
            created.append(inst)
            return inst

        monkeypatch.setattr(backends, "create_backend", fake_factory)

        state_db = tmp_path / "batch_state.db"
        out_dir = tmp_path / "batch_out"

        # 1. --dry-run previews filtered matches across both channels without creating DB or downloading
        res_dry = runner.invoke(
            cli.app,
            [
                "batch",
                "--chat",
                "@chan_a",
                "--chat",
                "@chan_b",
                "--include",
                "*.mp4",
                "--exclude",
                "*sample*",
                "--min-size",
                "10MB",
                "--after",
                "2026-01-01",
                "--match",
                "4k",
                "--by-chat",
                "--dry-run",
                "--state-db",
                str(state_db),
                "--out",
                str(out_dir),
                "--backend",
                "mtproto",
            ],
        )
        assert res_dry.exit_code == 0, res_dry.output
        assert "Dry-Run Preview" in res_dry.output
        assert "2 matched files" in res_dry.output
        assert "clip_4k.mp4" in res_dry.output
        assert "movie_4k.mp4" in res_dry.output
        assert "sample_4k.mp4" not in res_dry.output
        assert "small.mp4" not in res_dry.output
        assert "archive_4k.mp4" not in res_dry.output
        assert not state_db.exists()
        assert not out_dir.exists()
        assert created[0].download_calls == []
        assert created[0].closed is True

        # 2. Live batch run persists via on_page, runs both matched items, and closes cleanly
        res_live = runner.invoke(
            cli.app,
            [
                "batch",
                "--chat",
                "@chan_a",
                "--chat",
                "@chan_b",
                "--include",
                "*.mp4",
                "--exclude",
                "*sample*",
                "--min-size",
                "10MB",
                "--after",
                "2026-01-01",
                "--by-chat",
                "--job",
                "multi_test",
                "--state-db",
                str(state_db),
                "--out",
                str(out_dir),
                "--backend",
                "auto",
            ],
        )
        assert res_live.exit_code == 0, res_live.output
        assert state_db.exists()
        assert "2 completed" in res_live.output
        primary = [b for b in created[1:] if b.name == "mtproto"][0]
        assert len(primary.list_chat_calls) == 2
        assert all(call["has_on_page"] is True for call in primary.list_chat_calls)
        assert len(primary.download_calls) == 2

    def test_batch_chat_topic_pairing_rules(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("TG_API_ID", "12345")
        monkeypatch.setenv("TG_API_HASH", "0123456789abcdef")

        # Unit test pairing directly
        assert cli._pair_chats_and_topics(["@a"], ["Movies", "Series"]) == [
            ("@a", "Movies"),
            ("@a", "Series"),
        ]
        assert cli._pair_chats_and_topics(["@a", "@b"], ["Movies"]) == [
            ("@a", "Movies"),
            ("@b", "Movies"),
        ]
        assert cli._pair_chats_and_topics(["@a", "@b"], ["Movies", "Series"]) == [
            ("@a", "Movies"),
            ("@b", "Series"),
        ]

        # Mismatched counts fail cleanly with exit code 2
        res_bad = runner.invoke(
            cli.app,
            [
                "batch",
                "--chat",
                "@a",
                "--chat",
                "@b",
                "--topic",
                "T1",
                "--topic",
                "T2",
                "--topic",
                "T3",
                "--dry-run",
            ],
        )
        assert res_bad.exit_code == 2
        assert "Cannot pair" in res_bad.output

        # Invalid --min-size fails cleanly with exit code 2
        res_bad_size = runner.invoke(
            cli.app,
            ["batch", "--chat", "@a", "--min-size", "not-a-size", "--dry-run"],
        )
        assert res_bad_size.exit_code == 2
        clean_err = re.sub(r"\x1b\[[0-9;]*m", "", res_bad_size.output)
        assert "Invalid --min-size" in clean_err
