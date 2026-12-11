"""Reproducible offline microbenchmark suite for telegram-premium-download.

Measures every local pipeline stage without needing Telegram credentials or network:
  1. AES-256-IGE crypto: hardware Rust `kuricrypt` vs pure-Python `pyaes`
  2. AES-256-CTR crypto (Telegram CDN): `kuricrypt.ctr256_decrypt`
  3. Async TCP StreamReader framing: `limit=4 MiB` + `readexactly` vs stock 64 KiB `data += chunk`
  4. Out-of-order disk I/O: `AsyncPwriteWriter` (`os.pwrite` + `os.fsync`)
  5. SQLite WAL batch queue: 4,000-item bulk enqueue + crash-recovery reset

Run via:
    uv run python scripts/benchmark_local.py
"""

from __future__ import annotations

import asyncio
import json
import os
import platform
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import kuricrypt
import pyaes
from rich.console import Console
from rich.table import Table

from telegram_premium_download.backends.mtproto_resume import AsyncPwriteWriter
from telegram_premium_download.batch import BatchQueueStore
from telegram_premium_download.models import MediaItem


def bench_kuricrypt_ige(size_mb: int = 32) -> dict[str, Any]:
    size = size_mb * 1024 * 1024
    data = b"\x5a" * size
    key = b"\x11" * 32
    iv = b"\x22" * 32
    kuricrypt.ige256_decrypt(b"\x00" * 64, key, iv)  # warm up

    t0 = time.perf_counter()
    out = kuricrypt.ige256_decrypt(data, key, iv)
    dt = max(time.perf_counter() - t0, 1e-9)
    assert len(out) == size
    return {
        "name": f"kuricrypt AES-256-IGE ({size_mb} MiB)",
        "bytes": size,
        "elapsed_s": dt,
        "mbs": size / dt / 1_000_000,
        "mibs": size / dt / (1024 * 1024),
    }


def bench_kuricrypt_ctr(size_mb: int = 32) -> dict[str, Any]:
    size = size_mb * 1024 * 1024
    data = b"\x3c" * size
    key = b"\x11" * 32
    iv = bytearray(b"\x22" * 16)
    state = bytearray(1)
    kuricrypt.ctr256_decrypt(b"\x00" * 64, key, bytearray(iv), bytearray(1))

    t0 = time.perf_counter()
    out = kuricrypt.ctr256_decrypt(data, key, iv, state)
    dt = max(time.perf_counter() - t0, 1e-9)
    assert len(out) == size
    return {
        "name": f"kuricrypt AES-256-CTR CDN ({size_mb} MiB)",
        "bytes": size,
        "elapsed_s": dt,
        "mbs": size / dt / 1_000_000,
        "mibs": size / dt / (1024 * 1024),
    }


def bench_pyaes_cbc_baseline(size_kb: int = 256) -> dict[str, Any]:
    """Pure-Python AES baseline (comparable to Telethon/Pyrogram without C/Rust crypto)."""
    size = size_kb * 1024
    data = b"\x5a" * size
    key = b"\x11" * 32
    iv = b"\x22" * 16
    enc = pyaes.AESModeOfOperationCBC(key, iv=iv)

    t0 = time.perf_counter()
    for off in range(0, size, 16):
        enc.decrypt(data[off : off + 16])
    dt = max(time.perf_counter() - t0, 1e-9)
    return {
        "name": f"pyaes pure-Python AES ({size_kb} KiB)",
        "bytes": size,
        "elapsed_s": dt,
        "mbs": size / dt / 1_000_000,
        "mibs": size / dt / (1024 * 1024),
    }


async def _bench_stream_mode(
    *,
    stream_limit: int,
    use_readexactly: bool,
    total_mib: int = 64,
    frame_kib: int = 512,
    seg_kib: int = 16,
) -> dict[str, Any]:
    frame_size = frame_kib * 1024
    seg_size = seg_kib * 1024
    num_frames = (total_mib * 1024 * 1024) // frame_size
    payload = b"\xab" * frame_size
    pause_count = 0

    async def handle_client(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            for _ in range(num_frames):
                for off in range(0, frame_size, seg_size):
                    writer.write(payload[off : off + seg_size])
                await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=stream_limit)
        transport = writer.transport
        try:
            orig_pause = transport.pause_reading

            def _counting_pause() -> None:
                nonlocal pause_count
                pause_count += 1
                orig_pause()

            transport.pause_reading = _counting_pause  # type: ignore[method-assign]
        except (AttributeError, TypeError):
            pause_count = -1  # C-extension transport (e.g. uvloop) does not allow patching

        t0 = time.perf_counter()
        if use_readexactly:
            for _ in range(num_frames):
                buf = await asyncio.wait_for(reader.readexactly(frame_size), timeout=10.0)
                assert len(buf) == frame_size
        else:
            for _ in range(num_frames):
                data = b""
                while len(data) < frame_size:
                    chunk = await asyncio.wait_for(
                        reader.read(frame_size - len(data)), timeout=10.0
                    )
                    if not chunk:
                        break
                    data += chunk
                assert len(data) == frame_size
        dt = max(time.perf_counter() - t0, 1e-9)
        writer.close()
        await writer.wait_closed()
    finally:
        server.close()
        await server.wait_closed()

    total_bytes = num_frames * frame_size
    label = (
        f"StreamReader 4 MiB + readexactly ({total_mib} MiB)"
        if use_readexactly
        else f"Stock 64 KiB + data += chunk ({total_mib} MiB)"
    )
    return {
        "name": label,
        "bytes": total_bytes,
        "elapsed_s": dt,
        "mbs": total_bytes / dt / 1_000_000,
        "mibs": total_bytes / dt / (1024 * 1024),
        "pauses": pause_count,
    }


async def bench_pwrite_disk(total_mib: int = 128, chunk_kib: int = 512) -> dict[str, Any]:
    chunk_size = chunk_kib * 1024
    num_chunks = (total_mib * 1024 * 1024) // chunk_size
    total_bytes = num_chunks * chunk_size
    chunk = os.urandom(chunk_size)

    with tempfile.TemporaryDirectory(prefix="tgdl-bench-io-") as td:
        dest = Path(td) / "out.bin"
        writer = AsyncPwriteWriter(dest, total_size=total_bytes, overwrite=True)
        writer.open(resume_existing=False)
        t0 = time.perf_counter()
        # Out-of-order stride write simulating concurrent chunk arrival
        order = list(range(0, num_chunks, 2)) + list(range(1, num_chunks, 2))
        for idx in order:
            await writer.enqueue_write(idx, idx * chunk_size, chunk)
        await writer.finalize(actual_size=total_bytes)
        dt = max(time.perf_counter() - t0, 1e-9)

    return {
        "name": f"AsyncPwriteWriter out-of-order + fsync ({total_mib} MiB)",
        "bytes": total_bytes,
        "elapsed_s": dt,
        "mbs": total_bytes / dt / 1_000_000,
        "mibs": total_bytes / dt / (1024 * 1024),
    }


def bench_sqlite_queue(num_items: int = 4000) -> dict[str, Any]:
    items = [
        MediaItem(
            chat_id=-100123456,
            message_id=i,
            file_name=f"file_{i:04d}.mkv",
            file_size=50 * 1024 * 1024,
            media_type="video",
            link_hint=f"@bench_chan:{i}",
            source_label="bench_chan/videos",
        )
        for i in range(1, num_items + 1)
    ]
    with tempfile.TemporaryDirectory(prefix="tgdl-bench-db-") as td:
        db = Path(td) / "queue.db"
        t0 = time.perf_counter()
        with BatchQueueStore(db) as store:
            store.ensure_run("bench", source="@bench_chan", backend="mtproto", output_dir=Path(td))
            added = store.enqueue_media_items("bench", items)
            assert added == num_items
            pending = store.list_pending("bench")
            assert len(pending) == num_items
            store.reset_interrupted_running("bench")
        dt = max(time.perf_counter() - t0, 1e-9)

    return {
        "name": f"SQLite WAL BatchQueueStore ({num_items:,} items)",
        "items": num_items,
        "elapsed_s": dt,
        "items_per_s": num_items / dt,
    }


async def run_all() -> dict[str, Any]:
    results = {
        "host": {
            "os": f"{platform.system()} {platform.release()}",
            "arch": platform.machine(),
            "python": platform.python_version(),
        },
        "crypto_ige": bench_kuricrypt_ige(32),
        "crypto_ctr": bench_kuricrypt_ctr(32),
        "crypto_pyaes": bench_pyaes_cbc_baseline(64),
        "stream_stock": await _bench_stream_mode(
            stream_limit=64 * 1024, use_readexactly=False, total_mib=64
        ),
        "stream_fast": await _bench_stream_mode(
            stream_limit=4 * 1024 * 1024, use_readexactly=True, total_mib=64
        ),
        "disk_pwrite": await bench_pwrite_disk(128, 512),
        "sqlite_4k": bench_sqlite_queue(4000),
    }
    return results


def main() -> None:
    res = asyncio.run(run_all())

    if "--json" in sys.argv:
        print(json.dumps(res, indent=2))
        return

    console = Console()
    h = res["host"]
    table = Table(
        title=f"tgdl Local Pipeline Microbenchmarks ({h['os']} {h['arch']}, Python {h['python']})",
        header_style="bold cyan",
        show_lines=True,
    )
    table.add_column("Stage / Benchmark", style="bold")
    table.add_column("Throughput / Rate", justify="right", style="bold green")
    table.add_column("Elapsed", justify="right")
    table.add_column("Notes", overflow="fold")

    for key in ("crypto_ige", "crypto_ctr", "crypto_pyaes"):
        r = res[key]
        note = ""
        if key == "crypto_ige":
            speedup = r["mbs"] / max(res["crypto_pyaes"]["mbs"], 1e-6)
            note = f"{speedup:,.0f}× faster than pure-Python pyaes (GIL-released Rust)"
        elif key == "crypto_ctr":
            note = "Hardware AES-CTR for Telegram CDN chunks"
        else:
            note = "Pure-Python baseline bottleneck (~1-2 MB/s)"
        table.add_row(
            r["name"],
            f"{r['mbs']:,.1f} MB/s ({r['mibs']:,.1f} MiB/s)",
            f"{r['elapsed_s'] * 1000:.1f} ms",
            note,
        )

    for key in ("stream_stock", "stream_fast"):
        r = res[key]
        table.add_row(
            r["name"],
            f"{r['mbs']:,.1f} MB/s ({r['mibs']:,.1f} MiB/s)",
            f"{r['elapsed_s'] * 1000:.1f} ms",
            f"pause_reading() calls: {r['pauses']}",
        )

    r_disk = res["disk_pwrite"]
    table.add_row(
        r_disk["name"],
        f"{r_disk['mbs']:,.1f} MB/s ({r_disk['mibs']:,.1f} MiB/s)",
        f"{r_disk['elapsed_s'] * 1000:.1f} ms",
        "Dedicated 2-worker executor, 32 MiB RAM cap",
    )

    r_db = res["sqlite_4k"]
    table.add_row(
        r_db["name"],
        f"{r_db['items_per_s']:,.0f} items/s",
        f"{r_db['elapsed_s'] * 1000:.1f} ms",
        "Bulk idempotent enqueue + read + crash-recovery check",
    )

    console.print(table)


if __name__ == "__main__":
    main()
