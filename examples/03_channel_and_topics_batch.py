"""Example 3: Multi-channel & Forum Topic SQLite batch download with filters."""

from __future__ import annotations

import asyncio
from pathlib import Path

from telegram_premium_download import (
    MediaFilter,
    TelegramDownloader,
    parse_date_timestamp,
    parse_size_bytes,
)


async def main() -> None:
    async with TelegramDownloader(backend="auto") as dl:
        # Optional: inspect Forum Topics inside a supergroup first.
        topics = await dl.list_topics("@my_forum_group")
        for t in topics:
            print(f"Topic {t.id}: {t.name}")

        # Build a file filter (globs, size range, date cutoff, media types, text match).
        flt = MediaFilter(
            media_types={"video", "document"},
            include_globs=["*.mp4", "*.mkv", "*.zip"],
            exclude_globs=["*sample*"],
            min_size=parse_size_bytes("50MB"),
            max_size=parse_size_bytes("4GB"),
            after=parse_date_timestamp("2026-01-01"),
        )

        # Download from multiple channels/topics concurrently with crash-safe SQLite resume.
        # Re-running with the same `job` skips completed files and resumes automatically.
        report = await dl.download_chat(
            chats=["@my_forum_group"],
            topics=["4K Movies", "Documentaries"],
            output_dir=Path("./downloads/library"),
            job="library_sync",
            concurrency=6,
            media_filter=flt,
            organize_by_chat=True,  # writes to downloads/library/<chat>/<topic>/...
            dedupe_names=True,  # prefixes <msg_id>_ so duplicate filenames never collide
            skip_existing=True,
        )
        print(
            f"Batch done: {report.stats.completed} completed, "
            f"{report.stats.skipped} skipped, {report.stats.failed} failed — "
            f"aggregate {report.average_mbs_decimal:.2f} MB/s"
        )


if __name__ == "__main__":
    asyncio.run(main())
