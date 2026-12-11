"""Example 2: Concurrent downloads, message-ID ranges, and multi-item albums."""

from __future__ import annotations

import asyncio
from pathlib import Path

from telegram_premium_download import TelegramDownloader


async def main() -> None:
    async with TelegramDownloader(backend="auto") as dl:
        # 1. Download multiple links and inclusive ID ranges concurrently over one warm socket.
        results = await dl.download_many(
            targets=[
                "https://t.me/channel_name/100-105",
                "https://t.me/c/1234567890/42",
                "me:10-12",
            ],
            output_dir=Path("./downloads/multi"),
            concurrency=6,
            continue_on_error=True,
        )
        for res in results:
            print(f"Downloaded {res.file_name} @ {res.average_mbs_decimal:.2f} MB/s")

        # 2. Download every photo/video in a grouped Telegram album from a single link.
        album_results = await dl.download(
            "https://t.me/channel_name/500",
            output_dir=Path("./downloads/album"),
            album=True,
        )
        print(f"Album complete: {len(album_results)} file(s)")


if __name__ == "__main__":
    asyncio.run(main())
