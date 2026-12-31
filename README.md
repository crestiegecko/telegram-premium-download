<p align="center">
  <img src="https://raw.githubusercontent.com/crestiegecko/telegram-premium-download/main/docs/assets/banner.png" alt="tgdl. Pixel art of a snowy owl driving a train of glowing crates through the snow under an aurora" width="100%">
</p>

<p align="center">
  <b>Download files from Telegram at the speed your Premium account allows.</b>
</p>

<p align="center">
  <a href="https://pypi.org/project/telegram-premium-download/"><img src="https://img.shields.io/pypi/v/telegram-premium-download" alt="PyPI version"></a>
  <a href="https://github.com/crestiegecko/telegram-premium-download/actions/workflows/ci.yml"><img src="https://github.com/crestiegecko/telegram-premium-download/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI status"></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/python-3.12%2B-blue.svg" alt="Python 3.12 or newer"></a>
  <a href="https://github.com/crestiegecko/telegram-premium-download/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-green.svg" alt="MIT license"></a>
</p>

`tgdl` downloads media from Telegram channels, groups, forum topics and Saved Messages, from the terminal or from Python. Many third-party clients top out at a few MB/s because they use Telegram's regular servers. `tgdl` uses the dedicated media servers, as the official apps do.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/crestiegecko/telegram-premium-download/main/docs/assets/benchmark-dark.svg">
  <img src="https://raw.githubusercontent.com/crestiegecko/telegram-premium-download/main/docs/assets/benchmark-light.svg" alt="Average download speed in MB/s: regular data center 5, tgdl with TDLib 11 to 13, tgdl with MTProto 87 to 100 for one file and 101 for six files at once, on a line measured at 111" width="100%">
</picture>

Your speed depends on your connection, account and data center. See the [full results and method](https://github.com/crestiegecko/telegram-premium-download/blob/main/docs/BENCHMARKS.md).

## Features

- **Fast, with a fallback.** A custom MTProto engine does the work, and Telegram's own TDLib takes over if it fails.
- **Made for big jobs.** Queue thousands of files, stop at any time, and pick up where you left off.
- **Precise filters.** Choose by name, type, size, date or caption, and preview before downloading.
- **Interactive picker.** Browse your chats and choose files without learning any flags.

## Quick start

You need Python 3.12 or newer, and Telegram Premium for the speeds above.

**1. Install**

```bash
uv tool install telegram-premium-download
```

Or use `pip install telegram-premium-download`. The command is `tgdl`, but the PyPI package called `tgdl` is an unrelated project.

**2. Add your API credentials** from [my.telegram.org/apps](https://my.telegram.org/apps) to `~/.config/tgdl/.env`:

```bash
TG_API_ID=12345678
TG_API_HASH=your_api_hash
```

**3. Sign in** by scanning a QR code for each engine with Telegram on your phone:

```bash
tgdl auth --qr
```

**4. Download**

```bash
tgdl download https://t.me/channel_name/1234
```

If something isn't working, `tgdl doctor` checks your setup.

## Examples

```bash
# Pick files interactively
tgdl pick

# A range of messages, six at a time
tgdl download @channel_name:100-150 --concurrency 6

# Every large video in a channel, as a job you can stop and resume
tgdl batch --chat @channel_name --include "*.mp4,*.mkv" --min-size 100MB --job videos
```

```python
import asyncio
from telegram_premium_download import TelegramDownloader


async def main() -> None:
    async with TelegramDownloader() as dl:
        result = await dl.download("https://t.me/channel_name/1234")
        print(f"{result.file_name}: {result.average_mbs_decimal:.1f} MB/s")


asyncio.run(main())
```

## Documentation

- [Command-line guide](https://github.com/crestiegecko/telegram-premium-download/blob/main/docs/USAGE.md)
- [Python SDK](https://github.com/crestiegecko/telegram-premium-download/blob/main/docs/SDK.md)
- [Configuration](https://github.com/crestiegecko/telegram-premium-download/blob/main/docs/CONFIGURATION.md)
- [How it works](https://github.com/crestiegecko/telegram-premium-download/blob/main/docs/ARCHITECTURE.md)
- [Benchmarks](https://github.com/crestiegecko/telegram-premium-download/blob/main/docs/BENCHMARKS.md)
- [Contributing](https://github.com/crestiegecko/telegram-premium-download/blob/main/CONTRIBUTING.md)

## Good to know

- `tgdl` doesn't unlock Premium. It helps a paid account reach the speeds it already has.
- Anyone with your session files can use your Telegram account. They live in `~/.local/share/tgdl`, or in `.tgdl_data` inside a project.
- Use your own API credentials and follow Telegram's Terms of Service. This project isn't affiliated with Telegram.
- It was built with AI assistance, including the artwork, and tested against a real Telegram Premium account.

[MIT License](https://github.com/crestiegecko/telegram-premium-download/blob/main/LICENSE)
