# telegram-premium-download (`tgdl`)

[![CI](https://github.com/crestiegecko/telegram-premium-download/actions/workflows/ci.yml/badge.svg)](https://github.com/crestiegecko/telegram-premium-download/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

> **Transparency note:** This project was built with the assistance of AI (architecture, protocol debugging, implementation, benchmarks, and documentation), then tested and verified live against a real Telegram Premium account on both Wi-Fi 6 and 1 Gbps wired Ethernet.

High-speed Python Telegram Premium media downloader engineered to break past the 2–5 MB/s ceiling of typical third-party clients and sustain **92–101 MB/s (~808 Mbps, 91% of 1 Gbps Ethernet) with 0 resets, 0 retries, and 0 `FLOOD_WAIT`s** on Telegram Premium accounts.

---

## Real-World Benchmark Results (385.9 MiB Archive, Telegram Premium, DC4)

```text
Regular DC (--no-media-dc / Telethon / tdl)   ██▌                                         ~5.0 MB/s   (253+ FLOOD_WAITs)
TDLib v1.8.71 C++ (8×16, steady pre-tail)     ████████████████████                       ~41.0 MB/s   (20s tail stall -> 11–13 MB/s avg)
tgdl mtproto (Wi-Fi 6, 284 Mbps cap)          █████████████████▎                          34.6 MB/s   (97.3% Wi-Fi line rate, 0 resets)
tgdl mtproto single (1×32 @ 512 KiB, 1 GbE)   █████████████████████████████████████████████████▊  99.6 MB/s   (115.9 MiB/s peak, 0 resets)
tgdl mtproto batch ×6 (2.43 GB, 1 GbE)        ██████████████████████████████████████████████████▌ 101.0 MB/s  (91% of 1 GbE, 0 resets, 55% CPU)
```

Full live sweep tables, offline local microbenchmarks (`kuricrypt` **587.5 MB/s** AES-IGE / **5,145 MB/s** AES-CTR, `AsyncPwriteWriter` **1,229 MB/s**, SQLite **71k items/s**), and reproduction commands: **[docs/BENCHMARKS.md](docs/BENCHMARKS.md)** (`uv run python scripts/benchmark_local.py`).

Measured on macOS (Apple M1, Python 3.12, `uvloop`, `no_cache=True` fresh network transfers, **byte-for-byte SHA-256 verified** across `tdlib` and `mtproto`):

### 1 Gbps Wired Ethernet (`networkQuality`: 888 Mbps / 111.0 MB/s downlink, 18.7 ms RTT)

| Engine / Mode | Sustained Avg | Peak Speed | Data / Time | Resets / Retries / Floods | CPU (M1) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`mtproto` batch ×6** (`1×32 @ 512 KiB`, shared warm socket) | **101.00 MB/s** *(96.32 MiB/s)* | — | **2.43 GB** in `24.0s` | **0 / 0 / 0** | 55% |
| **`mtproto` batch ×4** (`1×32 @ 512 KiB`, shared warm socket) | **100.13 MB/s** *(95.49 MiB/s)* | — | **1.62 GB** in `16.2s` | **0 / 0 / 0** | 54% |
| **`mtproto` batch ×2** (`1×32 @ 512 KiB`, shared warm socket) | **93.78 MB/s** *(89.43 MiB/s)* | — | **0.81 GB** in `8.6s` | **0 / 0 / 0** | 49% |
| **`mtproto` single** (`1×32 @ 512 KiB`, default) | **87.33–99.62 MB/s** *(95.0 MiB/s)* | **115.86 MiB/s** *(121.5 MB/s)* | `385.9 MiB` in **4.06s** | **0 / 0 / 0** | 43–46% |
| **`mtproto` single** (`1×24 @ 512 KiB`, AIMD) | **91.42 MB/s** *(87.19 MiB/s)* | **108.36 MiB/s** *(113.6 MB/s)* | `385.9 MiB` in **4.43s** | **0 / 0 / 0** | 47% |
| **`tdlib`** (C++ TDLib v1.8.71, 8-conn) | **11.25–12.82 MB/s** *(~41 MB/s pre-tail)* | **46.50 MiB/s** | `385.9 MiB` in `31.6–36.0s` | 0 / 0 / 0 *(20s tail stall)* | — |

### Wi-Fi 6 (`networkQuality`: 284.1 Mbps / 35.5 MB/s downlink)

| Engine / Mode | Sustained Avg | Peak Speed | Time | Resets / Floods | Notes |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`mtproto`** (`512 KiB`, `media_only`) | **34.57 MB/s** *(97.3% line rate)* | **38.81–80.00 MiB/s** | **11.7s** | **0 / 0** | `FastTCPAbridgedO` + `DownloadSession` + `kuricrypt`; SHA-256 identical to TDLib |
| **`tdlib`** (C++ TDLib v1.8.71) | **34.25 MB/s** *(96.4% line rate)* | **49.17 MiB/s** | **11.8s** | **0 / 0** | 8-conn `media_only` pool, **0.001–0.002s** zero-copy finalization |
| Regular DC (`--no-media-dc` baseline) | ~5.0 MB/s | ~5.2 MiB/s | ~80s | heavy `FLOOD_WAIT` | Telegram's per-account regular-DC throttle (even with Premium) |

> **Why `1×32 @ 512 KiB` beats multi-socket pools on DC4:** Opening multiple concurrent TCP sockets on the same `auth_key` triggers Telegram DC4's edge socket recycler (`ConnectionResetError(54)` — and caused even TDLib's 8-socket pool to stall 20s at 98%). A **single deeply pipelined `FastTCPAbridgedO` socket** (`1×32 × 512 KiB = 16 MiB` in-flight window, `4 MiB` `StreamReader` + `4 MiB` `SO_RCVBUF`, lock-safe Obfuscated2, shared per-DC in-flight gate across concurrent batch files) eliminates resets completely and sustains **92–101 MB/s** at ~45–55% CPU! Local crypto & framing headroom on Apple M1 exceeds **488–730 MB/s**.

---

## Why Typical Third-Party Clients Stall at 2–5 MB/s (Even on Premium)

Direct source inspection of official Telegram clients (`tdlib/td`, `tdesktop`, `telegram-macos`) and third-party tools (`iyear/tdl`, `Telethon`, `Pyrogram` / `Kurigram`) reveals five root causes behind the 2–5 MB/s wall:

1. **Regular DC vs. `media_only` DC Routing (Primary Cap):** Telegram throttles `upload.getFile` over regular DC IPs to **~5 MiB/s per account—even with Premium**—and issues heavy `FLOOD_WAIT` penalties. Official clients resolve `dcOption.media_only = true` dynamically from `help.getConfig` to use dedicated media egress clusters (jumping throughput from ~5 MiB/s to 40–50+ MiB/s with zero flood waits).
2. **Missing In-Flight Pipelining & Bad Connection Geometry:** Sequential `upload.getFile` loops (`W = 1`) are strictly RTT-bound (`chunk_size / RTT`). Conversely, opening 20–64 unpipelined sockets triggers server resets. Official clients maintain **2–8 `media_only` TCP connections** sharing one DC auth key with **deep per-connection pipelining** (up to a **16 MiB** per-DC in-flight window).
3. **Kurigram/Pyrogram Wire-Level Traps:** Stock `TCP` omits `StreamReader(limit=...)` (pausing reads every 64 KiB) and uses quadratic `data += chunk` loops; built-in `TCPAbridgedO` encrypts stateful AES-CTR outside `self.lock` (corrupting keystreams under pipelining); and `Session.send()` / `pending_acks` race across concurrent tasks.
4. **Python Crypto, GIL & Sequential I/O:** Pure-Python AES (`pyaes`) bottlenecks at <1.5 MB/s, `cryptg` holds the GIL, and sequential chunk generators head-of-line block on slow packets. Fast downloads require hardware-accelerated AES-256-IGE (OpenSSL or Rust `kuricrypt` releasing the GIL) plus out-of-order positional writes (`os.pwrite`).
5. **TDLib First-Login Premium Restart Gotcha:** TDLib evaluates `is_premium` only once during `FileDownloadManager::start_up()` and `NetQueryDispatcher::wait_dc_init()`. On a brand-new session, the main DC initializes *before* `is_premium = true` is fetched, leaving the client stuck on the Free tier (2 connections / 2 MiB window) until TDLib is closed and reopened once. `tgdl` detects this automatically after fresh login and restarts TDLib once so the **8-connection / 16 MiB Premium pool** activates immediately.

> **Note:** Official app `api_id` impersonation does **not** affect download speed—Premium entitlement is strictly account-based; use your own personal credentials from `my.telegram.org`.

See [docs/BENCHMARKS.md](docs/BENCHMARKS.md) for the full live 1 GbE & Wi-Fi 6 benchmark sweep and offline reproduction script (`scripts/benchmark_local.py`).

---

## Dual-Backend & Wire-Resilience Architecture

Both engines sit behind a shared async `DownloaderBackend` protocol and can be selected automatically (`--backend auto`) or benchmarked side-by-side:

| Backend | Engine | Key Speed & Stability Features | Best For |
| :--- | :--- | :--- | :--- |
| **`auto`** *(default)* | Smart selector + automatic transient failover | Picks the fastest zero-reset **`mtproto`** (`1×32 @ 512 KiB`) engine by default and automatically fails over to **`tdlib`** on transient network/session/stall errors (never on permanent errors like missing messages). | Hands-free daily downloads & batch jobs. |
| **`mtproto`** | Custom **`FastTCPAbridgedO` + `DownloadSession` + `HealthySocketPool` + `kuricrypt` + `uvloop`** | Single deeply pipelined Obfuscated2 `media_only` socket (`1×32 × 512 KiB = 16 MiB` window, `limit=4 MiB` `StreamReader`, `4 MiB` `SO_RCVBUF`, `readexactly`, `TCP_NODELAY`), serialized `_send_lock` with inline 6.7 µs `mtproto.pack` & atomic `pending_acks`, shared per-DC in-flight gate across concurrent batch files, burst-deduplicated **AIMD**, **hedged tail requests**, **crash-safe `.tgdl.part` + `.tgdl.state.json` resume**, and bounded-memory `AsyncPwriteWriter`. | Maximum sustained speed (**99–101 MB/s** on 1 Gbps Ethernet, 0 resets), bypassing TDLib's 64/128 KiB part cap, and Forum Topic batching. |
| **`tdlib`** | Native C++ **TDLib v1.8.71** via `tdjson` (`nanobind`, zero-compile wheel) | Zero file bytes cross Python/GIL; 8-session `media_only` Premium pool & 16 MiB window (with automatic post-login Premium restart); **O(1) macOS APFS `clonefile(2)`** / POSIX `os.link` zero-copy finalization; `updateConnectionState` tracking, stall watchdog (`cancelDownloadFile` + resume), and automatic `FILE_REFERENCE_EXPIRED` re-resolution. | Official C++ fallback engine; zero-copy APFS finalization; >1 GiB single-file stability. |

---

## Quickstart

### 1. Install & Configure Credentials

Requires **Python 3.12+** (macOS, Linux, or Windows):

```bash
# Install directly from GitHub (puts `tgdl` directly on PATH)
uv tool install git+https://github.com/crestiegecko/telegram-premium-download.git
# Or with pip:
pip install git+https://github.com/crestiegecko/telegram-premium-download.git

# Or install from source for development:
git clone https://github.com/crestiegecko/telegram-premium-download.git
cd telegram-premium-download
uv sync --group dev
cp .env.example .env
```

Set your personal `TG_API_ID` and `TG_API_HASH` from [https://my.telegram.org/apps](https://my.telegram.org/apps) in `.env`, export them in your shell, or configure them once globally for `uv tool install` / `pip install`:

```bash
# Global XDG config (works from any working directory; sessions stored in ~/.local/share/tgdl)
mkdir -p ~/.config/tgdl
cat <<'EOF' > ~/.config/tgdl/.env
TG_API_ID=12345678
TG_API_HASH=0123456789abcdef0123456789abcdef
EOF
```

`tgdl` automatically loads `~/.config/tgdl/.env` first and lets a project-local `./.env` override it. Run `tgdl doctor` to inspect the active config source and resolved session `data_dir`.

### 2. Verify Your Environment (`doctor`)

Checks Python, `uvloop`, bundled TDLib (`1.8.71`), `kurigram`, live 8 MiB `kuricrypt` AES-IGE throughput, `FastTCPAbridgedO` / resume checkpoints, macOS APFS `clonefile(2)` zero-copy support, `.env` credentials, and local session directories:

```bash
uv run tgdl doctor
```

### 3. Authenticate (QR Code or Phone + 2FA)

```bash
# Authorize the default TDLib backend via terminal QR code
uv run tgdl auth --qr

# Or authorize both TDLib and custom MTProto sessions (enables --backend auto failover)
uv run tgdl auth --backend both --qr
```

Verify your active session and Telegram Premium status at any time:

```bash
uv run tgdl whoami
uv run tgdl whoami --backend mtproto
```

### 4. Find a Test File in Saved Messages

```bash
uv run tgdl list --limit 20
```

### 5. Benchmark Both Backends Side-by-Side (`>= 16 MB/s` Goal)

Forces fresh network transfers (`no_cache=True`, `resume=False`), suppresses noisy Pyrogram transport logs while Rich progress renders, cleans up temporary files unless `--keep` is passed, and prints a comparison table with wire health & finalization telemetry:

```bash
uv run tgdl bench me:<message_id>

# A/B test MTProto wire optimizations directly
uv run tgdl bench me:<message_id> --backends mtproto --no-obfuscated --no-hedging --no-adaptive
```

---

## Common CLI Usage

### Interactive Visual Picker (`tgdl pick`)

Don't want to memorize flags? Run the interactive Rich picker to visually browse your channels/groups/Saved Messages, select Forum Topics, filter files, and pick exact items (`1, 3, 5-10`, `all`):

```bash
uv run tgdl pick
```

### Smart Auto Selection, Ranges, Albums, Concurrency & Dry-Run (`tgdl download`)

`tgdl download` supports inclusive message-ID ranges, concurrent downloads over a single warm session (`--concurrency`), photo/video album expansion (`--album`), and offline/online `--dry-run` previews:

```bash
# Smart auto selection (MTProto primary with automatic TDLib failover on transient errors)
tgdl download me:42 --backend auto --out ./downloads

# Download a message-ID range concurrently over one warm session
tgdl download @channel_name:100-150 --concurrency 6 --out ./downloads --continue-on-error --skip-existing
tgdl download "https://t.me/channel_name/100-150" --concurrency 6 --out ./downloads

# Expand a grouped photo/video album into every member file before downloading
tgdl download https://t.me/channel_name/1234 --album --concurrency 4 --out ./downloads/album

# Preview expanded targets (ranges and/or albums) without downloading any files
tgdl download @channel_name:100-110 --dry-run
tgdl download https://t.me/channel_name/1234 --album --dry-run

# Resume an interrupted download cleanly (enabled by default; disable with --no-resume)
tgdl download me:42 --backend mtproto --resume

# Auto mode automatically prefers MTProto when explicit MTProto tuning flags are passed
tgdl download https://t.me/channel_name/1234 \
  --backend auto --connections 1 --pipeline 32 --chunk-kb 512

# A/B test regular DC throttling vs media_only DC
tgdl download me:42 --backend mtproto --no-media-dc --no-cache
```

### Discover Forum Topics (`tgdl topics`)

List all Forum Topics in any public or private supergroup with Topic IDs, status badges (Pinned/Closed), and copy-pasteable `--topic` flags:

```bash
tgdl topics @forum_channel
tgdl topics https://t.me/c/1234567890 --backend auto
```

### Multi-Channel, Multi-Topic Batching, File Filtering & Dry-Run (`tgdl batch`)

Use `tgdl batch` for large multi-thousand-file jobs across one or many channels and forum topics. It streams discovered pages incrementally into a **SQLite WAL queue** (`<data_dir>/batch/<job>.db`), runs **4–8+ concurrent files** over a shared warm session with per-item `--backend auto` failover, auto-refreshes `file_reference`s on long runs, organizes outputs into per-channel/topic subfolders (`--by-chat`), and resumes cleanly after `Ctrl+C`:

```bash
# Multi-channel batching organized into per-channel subfolders (--by-chat)
tgdl batch --chat @channel_a --chat @channel_b --by-chat \
  --job multi_chan --concurrency 6 --dedupe-names --out ./downloads/archive

# Multi-topic batching inside a forum supergroup (pairs 1 chat + N topics, N chats + 1 topic, or N + N)
tgdl batch --chat @forum_channel --topic "Movies" --topic "Series" --by-chat \
  --job forum_media --concurrency 6 --dedupe-names --out ./downloads/forum

# Or point directly at a Forum Topic URL
tgdl batch --chat "https://t.me/forum_channel/42" --job topic_42 --concurrency 6

# Rich file filtering + --dry-run preview (count, total size, per-source breakdown, top files)
tgdl batch --chat @channel_a --chat @channel_b \
  --include "*.mp4,*.mkv,*.zip" --exclude "*sample*,*.jpg" \
  --min-size 10MB --max-size 4GB \
  --after 2026-01-01 --before 2026-12-31 \
  --match "4K" --by-chat --dry-run

# Run the filtered multi-channel job after verifying the dry-run preview
tgdl batch --chat @channel_a --chat @channel_b \
  --include "*.mp4,*.mkv" --min-size 10MB --after 2026-01-01 --match "4K" \
  --by-chat --job 4k_archive --concurrency 6 --dedupe-names --out ./downloads/4k

# Download a specific message-ID range
tgdl batch --chat @channel_name --min-id 1000 --max-id 5000 --job range_job --concurrency 4 --dedupe-names

# Queue thousands of links/ranges from a file with SQLite resume
tgdl batch --from-file links.txt --job bulk_links --concurrency 6 --backend auto

# Resume an interrupted job cleanly (and retry any failed items)
tgdl batch --job multi_chan --retry-failed
```

### Multi-Target & `--from-file` Quick Downloads (`tgdl download`)

Quick multi-target runs reuse **one warm started backend** across all targets (zero reconnect overhead per file) and render an aggregate Rich batch summary table:

```bash
# Download multiple targets or ranges in one warm session
tgdl download me:42 me:43 https://t.me/channel_name/100-105 \
  --concurrency 4 --backend auto --out ./downloads --continue-on-error --skip-existing

# Or load targets and ranges from a file (one per line; '#' comments and blank lines ignored)
cat <<'EOF' > targets.txt
# 4K archive batch
me:42
@channel_name:100-110
https://t.me/c/1234567890/78
EOF

tgdl download --from-file targets.txt \
  --concurrency 4 --backend auto --out ./downloads --continue-on-error --skip-existing
```

---

## Python SDK (`TelegramDownloader`)

Use `TelegramDownloader` directly from Python with full async context-manager lifecycle, automatic `mtproto` → `tdlib` failover, album expansion, concurrent range downloads, topic discovery, and SQLite-backed multi-channel batching:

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

### Supported Target Formats

- `https://t.me/<channel>/<msg_id>` or `t.me/<channel>/<msg_id>`
- `https://t.me/<channel>/<topic_id>/<msg_id>` (public forum topic message)
- `https://t.me/c/<channel_id>/<msg_id>` or `https://t.me/c/<channel_id>/<topic_id>/<msg_id>` (private channel/forum)
- `@channel:<msg_id>` or `@channel/<msg_id>`
- `me:<msg_id>` or `saved/<msg_id>` (Saved Messages)
- `-1001234567890:<msg_id>` (numeric chat ID)
- **Inclusive message-ID ranges**: `https://t.me/<channel>/100-150`, `https://t.me/<channel>/<topic_id>/100-150`, `https://t.me/c/<channel_id>/10-25`, `@channel:10-25`, `me:50-60`, `-1001234567890:10-20`

### Environment Variables (`.env`)

All settings use the `TG_` prefix:

- `TG_API_ID`, `TG_API_HASH` — required Telegram API credentials
- `TG_DEFAULT_BACKEND` — `auto` (default — prefers `mtproto` with automatic `tdlib` failover), `mtproto`, or `tdlib`
- `TG_DATA_DIR` — session/database directory (auto-selects `./.tgdl_data` for local projects or `~/.local/share/tgdl` when using global `~/.config/tgdl/.env`)
- `TG_DOWNLOAD_DIR` — default output directory (default: `downloads`)
- `TG_TDLIB_LOG_VERBOSITY` — TDLib C++ log verbosity `0..5` (default: `0`)
- `TG_TDLIB_AUTO_RESTART_PREMIUM` — auto-restart TDLib once after fresh Premium login (default: `true`)
- `TG_TDLIB_STALL_TIMEOUT` — seconds without progress before TDLib watchdog restarts download (default: `20.0`)
- `TG_TDLIB_MAX_STALLS` — max stall recovery restarts per TDLib download (default: `3`)
- `TG_MTPROTO_CONNECTIONS` — parallel `media_only` TCP connections `1..16` (default: `1` — avoids DC auth-key resets)
- `TG_MTPROTO_PIPELINE` — in-flight requests per connection `1..64` (default: `32` × `512 KiB` = `16 MiB` window)
- `TG_MTPROTO_CHUNK_SIZE` — chunk size in bytes, power of 2 in `4096..1048576` (default: `524288` = 512 KiB)
- `TG_MTPROTO_USE_MEDIA_DC` — route to `media_only` DCs (default: `true`)
- `TG_MTPROTO_ALLOW_CDN` — enable Telegram CDN redirects (default: `true`)
- `TG_MTPROTO_OBFUSCATED` — use lock-safe `FastTCPAbridgedO` Obfuscated2 transport (default: `true`)
- `TG_MTPROTO_ADAPTIVE_WINDOW` — enable burst-deduplicated AIMD concurrency window (default: `true`)
- `TG_MTPROTO_HEDGING` — enable hedged tail/straggler requests (default: `true`)
- `TG_MTPROTO_RESUME` — persist crash-safe `.tgdl.part` + `.tgdl.state.json` checkpoints (default: `true`)
- `TG_MTPROTO_STREAM_LIMIT` — `asyncio.StreamReader` high-water limit in bytes (default: `4194304`)
- `TG_MTPROTO_RCVBUF` — TCP `SO_RCVBUF` socket buffer in bytes (default: `4194304`)

---

## Development & Tests

```bash
uv run pytest -v -W default
uvx ruff check src tests
uvx ruff format --check src tests
uv build && uvx twine check dist/*
```

## Disclaimer & License

- **Official Telegram Entitlement Only:** This tool does **not** bypass, spoof, or unlock Telegram Premium without a paid subscription. It simply fixes client-side protocol/transport bottlenecks (`media_only` DC routing, deep pipelining, hardware crypto, and stream buffering) so your legitimate Telegram Premium account can actually reach its server-allowed speeds.
- You must supply your own personal `TG_API_ID` / `TG_API_HASH` from [my.telegram.org](https://my.telegram.org/apps) and respect Telegram's Terms of Service.
- Released under the [MIT License](LICENSE).
