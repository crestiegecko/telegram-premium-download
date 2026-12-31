# Benchmarks

All live measurements below were recorded on **Apple M1 (macOS, Python 3.12, `uvloop`)** against a **Telegram Premium** account on **DC4**, downloading a **385.9 MiB (`404,642,356` byte)** archive with `no_cache=True` and `resume=False` (fresh network transfer every run), with **byte-for-byte SHA-256 parity verified** between `tdlib` and `mtproto`.

## Summary

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/benchmark-dark.svg">
  <img src="assets/benchmark-light.svg" alt="Average download speed in MB/s: regular data center 5, TDLib 11 to 13, MTProto 87 to 100 for one file and 101 for six files" width="100%">
</picture>

## Wired 1 Gbps Ethernet

Network baseline via Apple `networkQuality -s`: **887.97 Mbps (~111.0 MB/s) downlink**, 834.97 Mbps uplink, 18.66 ms idle latency.

| Engine / Mode | Sustained Avg | Peak Speed | Data / Time | Resets | Retries | `FLOOD_WAIT` | M1 CPU | SHA-256 Parity |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`mtproto` batch ×6** (`1×32 @ 512 KiB`, 1 warm socket) | **101.00 MB/s** *(96.32 MiB/s)* | — | **2.43 GB** / `24.04s` | **0** | **0** | **0** | 55% | **MATCH** |
| **`mtproto` batch ×4** (`1×32 @ 512 KiB`, 1 warm socket) | **100.13 MB/s** *(95.49 MiB/s)* | — | **1.62 GB** / `16.17s` | **0** | **0** | **0** | 54% | **MATCH** |
| **`mtproto` single** (`1×32 @ 512 KiB`, `v0.4.0` default) | **99.62 MB/s** *(95.00 MiB/s)* | **108.71 MiB/s** *(114.0 MB/s)* | `385.9 MiB` / **4.06s** | **0** | **0** | **0** | ~45% | **MATCH** |
| **`mtproto` batch ×2** (`1×32 @ 512 KiB`, 1 warm socket) | **93.78 MB/s** *(89.43 MiB/s)* | — | **0.81 GB** / `8.63s` | **0** | **0** | **0** | 49% | **MATCH** |
| **`mtproto` single** (`1×32 @ 512 KiB`, earlier runs) | **87.33–92.53 MB/s** | **115.86 MiB/s** *(121.5 MB/s)* | `385.9 MiB` / `4.37–4.63s` | **0** | **0** | **0** | 43–46% | **MATCH** |
| **`mtproto` single** (`1×24 @ 512 KiB`, AIMD) | **91.42 MB/s** *(87.19 MiB/s)* | **108.36 MiB/s** *(113.6 MB/s)* | `385.9 MiB` / `4.43s` | **0** | **0** | **0** | 47% | **MATCH** |
| **`tdlib` v1.8.71 C++** (`8×16`, 128 KiB parts) | **11.25–12.82 MB/s** *(~41 MB/s pre-tail)* | **46.50 MiB/s** | `385.9 MiB` / `31.6–36.0s` | 0 | 0 | 0 | — | Reference |

## Connections and chunk size

Testing on 1 Gbps Ethernet isolated why multi-socket downloaders stall or reset on DC4 `media_only`:

| Config (`conns × pipe @ chunk`) | In-Flight Window | Sustained Avg | Peak MiB/s | Time | Resets | Retries | Takeaway |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **`1×32 @ 512 KiB` (AIMD, `rcv=4M`)** | **16 MiB** | **87.33–99.62 MB/s** | **115.86 MiB/s** | **4.06–4.63s** | **0** | **0** | **Optimal default** — full 16 MiB window, zero resets |
| `1×24 @ 512 KiB` (AIMD, `rcv=4M`) | 12 MiB | **91.42 MB/s** | 108.36 MiB/s | 4.43s | **0** | **0** | Zero resets, smooth AIMD ramp |
| `1×16 @ 512 KiB` (`rcv=4M`) | 8 MiB | 62.63–81.05 MB/s | 91.09 MiB/s | 4.99–6.46s | **0** | **0** | Zero resets, slightly smaller BDP window |
| `1×16 @ 1024 KiB` (`rcv=4M`) | 16 MiB | 65.32 MB/s | 79.03 MiB/s | 6.20s | **0** | **0** | Zero resets, coarser chunk granularity |
| `1×24 @ 1024 KiB` (`rcv=4M`) | 24 MiB | 41.50 MB/s | 80.57 MiB/s | 9.75s | 9 | 216 | Exceeds DC4's 16 MiB in-flight ceiling |
| `2×16 @ 512 KiB` | 16 MiB | 74.19 MB/s | 82.78 MiB/s | 5.45s | 1 | 17 | Multi-socket on 1 auth key starts triggering resets |
| `2×8 @ 512 KiB` | 8 MiB | 74.00 MB/s | 82.08 MiB/s | 5.47s | 13 | 83 | Multi-socket reset penalty under 1 GbE load |
| `2×16 @ 1024 KiB` | 32 MiB | 49.40 MB/s | 66.47 MiB/s | 8.19s | 11 | 251 | Both multi-socket and >16 MiB window exceeded |

**Key Insight:** Opening multiple simultaneous TCP sockets on the same DC4 `auth_key` triggers server-side `ConnectionResetError(54)` socket recycling (and caused even TDLib's 8-socket pool to stall ~20 s at 98%). A **single deeply pipelined `FastTCPAbridgedO` socket** (`1×32 @ 512 KiB` = exact 16 MiB Premium window, `4 MiB` `StreamReader`, `4 MiB` `SO_RCVBUF`, lock-safe Obfuscated2 CTR, shared per-DC in-flight gate across concurrent batch files) completely eliminates resets while reaching ~91% of the measured 888 Mbps downlink (81% of nominal 1 Gbps).

## Wi-Fi 6

Network baseline via `networkQuality`: 284.1 Mbps (35.5 MB/s) downlink.

| Engine / Mode | Sustained Avg | % of Wi-Fi Capacity | Peak MiB/s | Time | Resets / Floods |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`mtproto`** (`512 KiB`, `media_only`) | **34.57 MB/s** | **97.3%** | 38.81–80.00 MiB/s | **11.7s** | **0 / 0** |
| **`tdlib` v1.8.71 C++** (`8×16`, APFS/move `0.001s`) | **34.25 MB/s** | **96.4%** | 49.17 MiB/s | **11.8s** | **0 / 0** |
| Regular DC (`--no-media-dc` baseline) | ~5.0 MB/s | ~14% | ~5.2 MiB/s | ~80s | heavy `FLOOD_WAIT` |

## Local processing speed

Measured via `uv run python scripts/benchmark_local.py` on Apple M1 (Python 3.12):

| Local Pipeline Stage | Measured Throughput / Rate | Elapsed | Notes |
| :--- | :---: | :---: | :--- |
| **`kuricrypt` AES-256-IGE** (32 MiB) | **587.5 MB/s** *(560.3 MiB/s)* | `57.1 ms` | **~1,059× faster** than pure-Python `pyaes`; releases GIL |
| **`kuricrypt` AES-256-CTR CDN** (32 MiB) | **5,145.5 MB/s** *(4,907.1 MiB/s)* | `6.5 ms` | Hardware ARMv8-CE AES-CTR for Telegram CDN |
| **`pyaes` pure-Python AES** (64 KiB baseline) | **0.56 MB/s** *(0.53 MiB/s)* | `118.1 ms` | Why pure-Python MTProto stalls without native crypto |
| **`StreamReader` 4 MiB + `readexactly`** (64 MiB) | **2,207.6 MB/s** *(2,105.4 MiB/s)* | `30.4 ms` | **0** `pause_reading()` backpressure pauses |
| Stock 64 KiB `StreamReader` + `data += chunk` | 1,792.4 MB/s *(1,709.4 MiB/s)* | `37.4 ms` | **256** `pause_reading()` stalls (2× slower on WAN 16 KiB segs) |
| **`AsyncPwriteWriter`** out-of-order + `fsync` (128 MiB) | **1,229.1 MB/s** *(1,172.1 MiB/s)* | `109.2 ms` | Dedicated 2-worker executor, 32 MiB RAM cap |
| **SQLite WAL `BatchQueueStore`** (4,000 items) | **71,148 items/s** | `56.2 ms` | Bulk idempotent enqueue + query + crash-recovery reset |

## Run your own

### Without a Telegram account
```bash
uv run python scripts/benchmark_local.py
# Or JSON output for CI/scripts:
uv run python scripts/benchmark_local.py --json
```

### Against Telegram
```bash
# Compare both engines on any >100 MB file (forces fresh network transfer, cleans up temp files):
uv run tgdl bench me:<message_id>

# Compare media_only DC vs regular DC (--no-media-dc):
uv run tgdl bench me:<message_id> --backends mtproto
uv run tgdl bench me:<message_id> --backends mtproto --no-media-dc

# Sweep custom concurrency/pipeline/chunk settings:
uv run tgdl bench me:<message_id> --backends mtproto --connections 1 --pipeline 32 --chunk-kb 512
```
