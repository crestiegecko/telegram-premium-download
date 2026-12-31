# Python SDK

`TelegramDownloader` offers everything the command line does, from async Python. Sign in once with `tgdl auth` first; the SDK uses the same session and settings.

```python
import asyncio
from telegram_premium_download import (
    MediaFilter,
    TelegramDownloader,
    parse_date_timestamp,
    parse_size_bytes,
)


async def main() -> None:
    async with TelegramDownloader(backend="auto", download_dir="./downloads") as dl:
        # 1. Single file or grouped photo/video album
        res = await dl.download("https://t.me/channel_name/1234")
        print(f"Downloaded {res.file_name} at {res.average_mbs_decimal:.1f} MB/s")

        album_results = await dl.download("https://t.me/channel_name/1250", album=True)
        print(f"Downloaded {len(album_results)} album item(s)")

        # 2. Concurrent download over message-ID ranges
        many = await dl.download_many(["@channel_name:100-120"], concurrency=6)
        print(f"Completed {len(many)} files")

        # 3. Inspect forum topics & filtered media
        topics = await dl.list_topics("@forum_channel")
        for t in topics:
            print(f"Topic {t.id}: {t.name}")

        flt = MediaFilter(
            include_globs=["*.mp4", "*.mkv"],
            exclude_globs=["*sample*"],
            min_size=parse_size_bytes("10MB"),
            after=parse_date_timestamp("2026-01-01"),
            match_text="4K",
        )
        matched = await dl.list_media("@channel_name", media_filter=flt)
        print(f"Matched {len(matched)} files")

        # 4. Crash-safe SQLite multi-channel batch organized into per-chat folders
        report = await dl.download_chat(
            ["@channel_a", "@channel_b"],
            job="sdk_archive",
            concurrency=6,
            media_filter=flt,
            organize_by_chat=True,
        )
        print(f"Batch finished: {report.stats.completed} files @ {report.average_mbs_decimal:.1f} MB/s")


asyncio.run(main())
```

Runnable scripts are in [`examples/`](../examples).

For an end date that includes the whole day, use `parse_date_timestamp("2026-12-31", end_of_day=True)`.
