"""Offline unit tests for the interactive Rich picker (`tgdl pick` / `interactive.py`)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from rich.console import Console

from telegram_premium_download.interactive import (
    parse_selection,
    render_chats_table,
    render_numbered_files_table,
    render_numbered_topics_table,
    run_interactive_picker,
)
from telegram_premium_download.models import (
    AccountStatus,
    ChatSummary,
    DownloadResult,
    ForumTopicInfo,
    MediaItem,
)


class TestParseSelection:
    def test_single_list_range_and_all(self) -> None:
        assert parse_selection("3", 10) == [3]
        assert parse_selection("1, 3, 5-7", 10) == [1, 3, 5, 6, 7]
        assert parse_selection("7-5 2", 10) == [2, 5, 6, 7]
        assert parse_selection("all", 4) == [1, 2, 3, 4]
        assert parse_selection("*", 3) == [1, 2, 3]

    @pytest.mark.parametrize("bad", ["", "0", "11", "1-12", "abc", "1-a"])
    def test_invalid_selections(self, bad: str) -> None:
        with pytest.raises(ValueError):
            parse_selection(bad, 10)


class _FakeInteractiveSDK:
    def __init__(self, tmp_path: Path) -> None:
        from telegram_premium_download.config import Settings

        self.settings = Settings(_env_file=None, api_id=1, api_hash="0123456789abcdef")
        self.tmp_path = tmp_path
        self.downloaded: list[str] = []

    async def whoami(self) -> AccountStatus:
        return AccountStatus(
            backend="mtproto",
            authorized=True,
            user_id=42,
            username="tester",
            is_premium=True,
            engine_version="kurigram 2.2.28 + kuricrypt",
        )

    async def list_chats(self, limit: int = 50) -> list[ChatSummary]:
        return [
            ChatSummary(id=42, title="Saved Messages", chat_ref="me", chat_type="saved"),
            ChatSummary(
                id=-100999,
                title="Media Forum",
                chat_ref="@media_forum",
                username="media_forum",
                chat_type="supergroup",
                is_forum=True,
            ),
        ]

    async def list_topics(self, chat: str | int) -> list[ForumTopicInfo]:
        return [
            ForumTopicInfo(id=10, name="4K Movies", is_pinned=True),
            ForumTopicInfo(id=20, name="Docs"),
        ]

    async def list_media(
        self,
        chat: str | int = "me",
        *,
        topic: str | int | None = None,
        limit: int | None = None,
        media_filter: Any = None,
    ) -> list[MediaItem]:
        return [
            MediaItem(
                chat_id=-100999,
                message_id=101,
                file_name="movie1.mkv",
                file_size=500_000_000,
                media_type="video",
                link_hint="@media_forum:101",
                date=1770000000.0,
            ),
            MediaItem(
                chat_id=-100999,
                message_id=102,
                file_name="movie2.mkv",
                file_size=600_000_000,
                media_type="video",
                link_hint="@media_forum:102",
                date=1770000100.0,
            ),
        ]

    async def download(
        self,
        target: Any,
        output_dir: Path | str | None = None,
        *,
        on_progress: Any = None,
        album: bool = False,
    ) -> DownloadResult:
        raw = target if isinstance(target, str) else target.raw
        self.downloaded.append(raw)
        out = Path(output_dir or self.tmp_path) / "movie1.mkv"
        return DownloadResult(
            backend="mtproto",
            file_path=out,
            file_name=out.name,
            total_bytes=500_000_000,
            elapsed_seconds=5.0,
            average_bps=100_000_000.0,
            peak_bps=110_000_000.0,
            is_premium=True,
        )

    async def download_many(
        self,
        targets: list[str],
        *,
        output_dir: Path | str | None = None,
        concurrency: int = 4,
        continue_on_error: bool = True,
    ) -> list[DownloadResult]:
        return [await self.download(t, output_dir) for t in targets]


class TestInteractiveFlow:
    async def test_browse_forum_topic_and_pick_files(self, tmp_path: Path) -> None:
        sdk = _FakeInteractiveSDK(tmp_path)
        console = Console(record=True, width=100)
        # Scripted answers:
        # 1 (browse) -> 2 (Media Forum) -> 1 (4K Movies topic) -> n (no filter)
        # -> out_dir -> 30 (limit) -> 1,2 (pick both files) -> 4 (concurrency) -> q (quit)
        answers = iter(["1", "2", "1", "n", str(tmp_path / "dl"), "30", "1,2", "4", "q"])

        await run_interactive_picker(
            sdk,  # type: ignore[arg-type]
            default_out=tmp_path / "dl",
            console=console,
            prompt_fn=lambda _label, default="": next(answers, default),
        )

        assert sdk.downloaded == ["@media_forum:101", "@media_forum:102"]
        text = console.export_text()
        assert "Media Forum" in text
        assert "4K Movies" in text
        assert "movie1.mkv" in text

    def test_table_renderers(self) -> None:
        console = Console(record=True, width=100)
        console.print(
            render_chats_table([ChatSummary(1, "Saved Messages", "me", chat_type="saved")])
        )
        console.print(
            render_numbered_topics_table("Forum", [ForumTopicInfo(1, "General", is_pinned=True)])
        )
        console.print(
            render_numbered_files_table(
                "Forum",
                [MediaItem(1, 5, "clip.mp4", 10_485_760, media_type="video", date=1770000000.0)],
            )
        )
        out = console.export_text()
        assert "Saved Messages" in out
        assert "General" in out
        assert "clip.mp4" in out
