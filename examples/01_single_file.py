"""Example 1: Download a single Telegram file with live speed progress."""

from __future__ import annotations

import asyncio
from pathlib import Path

from telegram_premium_download import ProgressEvent, TelegramDownloader


def on_progress(ev: ProgressEvent) -> None:
    pct = (ev.downloaded_bytes / ev.total_bytes * 100.0) if ev.total_bytes else 0.0
    mbs = ev.instant_bps / 1_000_000
    print(
        f"\r{ev.file_name}: {pct:5.1f}% "
        f"({ev.downloaded_bytes / 1_048_576:.1f}/{ev.total_bytes / 1_048_576:.1f} MiB) "
        f"@ {mbs:.1f} MB/s",
        end="",
        flush=True,
    )


async def main() -> None:
    # Reads TG_API_ID / TG_API_HASH from .env, ~/.config/tgdl/.env, or environment.
    # You can also pass api_id=123456, api_hash="..." directly.
    async with TelegramDownloader(backend="auto") as dl:
        result = await dl.download(
            "https://t.me/channel_name/1234",  # or "me:1234", "https://t.me/c/1234567890/42"
            output_dir=Path("./downloads"),
            on_progress=on_progress,
        )
        print()
        print(
            f"Saved {result.file_path} ({result.total_bytes / 1_048_576:.1f} MiB) "
            f"in {result.elapsed_seconds:.2f}s — avg {result.average_mbs_decimal:.2f} MB/s"
        )


if __name__ == "__main__":
    asyncio.run(main())
