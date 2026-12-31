# How `tgdl` works

Why most clients are slow, and what each engine does about it. For measurements, see [BENCHMARKS.md](BENCHMARKS.md).

## Why many clients stall at 2–5 MB/s

Direct source inspection of official Telegram clients (`tdlib/td`, `tdesktop`, `telegram-macos`) and third-party tools (`iyear/tdl`, `Telethon`, `Pyrogram` / `Kurigram`) reveals five root causes behind the 2–5 MB/s wall:

1. **Regular servers instead of media servers (the main limit).** Telegram throttles `upload.getFile` over regular DC IPs to **~5 MiB/s per account—even with Premium**—and issues heavy `FLOOD_WAIT` penalties. Official clients resolve `dcOption.media_only = true` dynamically from `help.getConfig` to use dedicated media egress clusters (jumping throughput from ~5 MiB/s to 40–50+ MiB/s with zero flood waits).
2. **Too few requests in flight, or too many connections.** Sequential `upload.getFile` loops (`W = 1`) are strictly RTT-bound (`chunk_size / RTT`). Conversely, opening 20–64 unpipelined sockets triggers server resets. Official clients maintain **2–8 `media_only` TCP connections** sharing one DC auth key with **deep per-connection pipelining** (up to a **16 MiB** per-DC in-flight window).
3. **Transport problems in Kurigram and Pyrogram.** Stock `TCP` omits `StreamReader(limit=...)` (pausing reads every 64 KiB) and uses quadratic `data += chunk` loops; built-in `TCPAbridgedO` encrypts stateful AES-CTR outside `self.lock` (corrupting keystreams under pipelining); and `Session.send()` / `pending_acks` race across concurrent tasks.
4. **Slow encryption and sequential writes.** Pure-Python AES (`pyaes`) bottlenecks at <1.5 MB/s, `cryptg` holds the GIL, and sequential chunk generators head-of-line block on slow packets. Fast downloads require hardware-accelerated AES-256-IGE (OpenSSL or Rust `kuricrypt` releasing the GIL) plus out-of-order positional writes (`os.pwrite`).
5. **TDLib misses Premium on first sign-in.** TDLib evaluates `is_premium` only once during `FileDownloadManager::start_up()` and `NetQueryDispatcher::wait_dc_init()`. On a brand-new session, the main DC initializes *before* `is_premium = true` is fetched, leaving the client stuck on the Free tier (2 connections / 2 MiB window) until TDLib is closed and reopened once. `tgdl` detects this automatically after fresh login and restarts TDLib once so the **8-connection / 16 MiB Premium pool** activates immediately.

> **Note:** Official app `api_id` impersonation does **not** affect download speed—Premium entitlement is strictly account-based; use your own personal credentials from `my.telegram.org`.

See [BENCHMARKS.md](BENCHMARKS.md) for the full live 1 GbE & Wi-Fi 6 benchmark sweep and offline reproduction script (`scripts/benchmark_local.py`).

## The two engines

Both engines sit behind a shared async `DownloaderBackend` protocol and can be selected automatically (`--backend auto`) or benchmarked side-by-side:

| Backend | Engine | Key Speed & Stability Features | Best For |
| :--- | :--- | :--- | :--- |
| **`auto`** *(default)* | Smart selector + automatic transient failover | Picks the fastest zero-reset **`mtproto`** (`1×32 @ 512 KiB`) engine by default and automatically fails over to **`tdlib`** on transient network/session/stall errors (never on permanent errors like missing messages). | Hands-free daily downloads & batch jobs. |
| **`mtproto`** | Custom **`FastTCPAbridgedO` + `DownloadSession` + `HealthySocketPool` + `kuricrypt` + `uvloop`** | Single deeply pipelined Obfuscated2 `media_only` socket (`1×32 × 512 KiB = 16 MiB` window, `limit=4 MiB` `StreamReader`, `4 MiB` `SO_RCVBUF`, `readexactly`, `TCP_NODELAY`), serialized `_send_lock` with inline 6.7 µs `mtproto.pack` & atomic `pending_acks`, shared per-DC in-flight gate across concurrent batch files, burst-deduplicated **AIMD**, **hedged tail requests**, **crash-safe `.tgdl.part` + `.tgdl.state.json` resume**, and bounded-memory `AsyncPwriteWriter`. | Maximum sustained speed (**99–101 MB/s** on 1 Gbps Ethernet, 0 resets), bypassing TDLib's 64/128 KiB part cap, and Forum Topic batching. |
| **`tdlib`** | Native C++ **TDLib v1.8.71** via `tdjson` (`nanobind`, zero-compile wheel) | Zero file bytes cross Python/GIL; 8-session `media_only` Premium pool & 16 MiB window (with automatic post-login Premium restart); **O(1) macOS APFS `clonefile(2)`** / POSIX `os.link` zero-copy finalization; `updateConnectionState` tracking, stall watchdog (`cancelDownloadFile` + resume), and automatic `FILE_REFERENCE_EXPIRED` re-resolution. | Official C++ fallback engine; zero-copy APFS finalization; >1 GiB single-file stability. |

### Connection geometry

**Why `1×32 @ 512 KiB` beats multi-socket pools on DC4:** Opening multiple concurrent TCP sockets on the same `auth_key` triggers Telegram DC4's edge socket recycler (`ConnectionResetError(54)` — and caused even TDLib's 8-socket pool to stall 20s at 98%). A **single deeply pipelined `FastTCPAbridgedO` socket** (`1×32 × 512 KiB = 16 MiB` in-flight window, `4 MiB` `StreamReader` + `4 MiB` `SO_RCVBUF`, lock-safe Obfuscated2, shared per-DC in-flight gate across concurrent batch files) eliminates resets completely and sustains **92–101 MB/s** at ~45–55% CPU. Local crypto & framing headroom on Apple M1 exceeds **488–730 MB/s**.
