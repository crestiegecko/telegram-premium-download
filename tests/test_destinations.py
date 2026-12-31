"""Different messages that share a file name must never share an output file."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from telegram_premium_download import Settings, parse_date_timestamp, parse_target
from telegram_premium_download.backends import mtproto_backend as mt
from telegram_premium_download.backends.destinations import DestinationClaims
from telegram_premium_download.backends.mtproto_resume import AsyncPwriteWriter

CHUNK = 4096
SIZE = CHUNK * 8


def test_claims_keep_first_name_and_suffix_the_rest(tmp_path: Path) -> None:
    claims = DestinationClaims()
    first, second = parse_target("@channel:1"), parse_target("@channel:2")

    assert claims.claim(tmp_path, "video.mp4", first).name == "video.mp4"
    assert claims.claim(tmp_path, "video.mp4", second).name == "video_2.mp4"
    # Retries and failover of the same message resolve to the same path.
    assert claims.claim(tmp_path, "video.mp4", first).name == "video.mp4"
    assert claims.claim(tmp_path, "video.mp4", second).name == "video_2.mp4"
    # Another directory is a separate namespace.
    assert claims.claim(tmp_path / "b", "video.mp4", second).name == "video.mp4"


def test_claims_handle_case_and_suffix_clashes(tmp_path: Path) -> None:
    claims = DestinationClaims()
    assert claims.claim(tmp_path, "a.mp4", parse_target("@chan_one:7")).name == "a.mp4"
    assert claims.claim(tmp_path, "A.MP4", parse_target("@chan_two:7")).name == "A_7.MP4"
    assert claims.claim(tmp_path, "a.mp4", parse_target("@chan_three:7")).name == "a_7_2.mp4"


def test_claims_never_rename_an_explicit_name(tmp_path: Path) -> None:
    claims = DestinationClaims()
    for msg_id in (1, 2):
        target = parse_target(f"@channel:{msg_id}")
        assert claims.claim(tmp_path, "mine.zip", target, explicit_name=True).name == "mine.zip"


@pytest.mark.parametrize("concurrent", [False, True])
async def test_mtproto_same_name_downloads_stay_separate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, concurrent: bool
) -> None:
    class _FakePool:
        def __init__(self, *_: Any, **__: Any) -> None: ...

        async def download(self, *, location: Any, dest_path: Path, **kw: Any) -> Any:
            writer = AsyncPwriteWriter(dest_path, SIZE, overwrite=kw["overwrite"])
            writer.open()
            for offset in range(0, SIZE, CHUNK):
                await writer.write_at(offset, bytes([location]) * CHUNK)
                await asyncio.sleep(0)
            path = await writer.finalize(actual_size=SIZE)
            return mt.PoolDownloadMetrics(
                file_path=path,
                file_name=path.name,
                total_bytes=SIZE,
                elapsed_seconds=1.0,
                average_bps=1.0,
                peak_bps=1.0,
                dc_id=4,
                is_media_dc=True,
                is_cdn=False,
                connections=1,
                pipeline_depth=1,
                chunk_size=CHUNK,
                flood_waits=0,
                retries=0,
            )

    def _descriptor(msg: Any) -> mt.MediaDescriptor:
        return mt.MediaDescriptor(
            location=msg.id,
            dc_id=4,
            file_size=SIZE,
            file_name="video.mp4",
            mime_type="video/mp4",
            media_type="video",
            file_id="x",
        )

    async def _noop() -> None: ...

    async def _resolve(target: Any) -> Any:
        return SimpleNamespace(id=target.message_id)

    monkeypatch.setattr(mt, "MediaPoolDownloader", _FakePool)
    monkeypatch.setattr(mt, "_extract_media_descriptor", _descriptor)
    backend = mt.MtprotoBackend(Settings(api_id=1, api_hash="x", data_dir=tmp_path / "s"))
    backend._authorized = True
    backend._cached_is_premium = True
    backend._session_manager = SimpleNamespace()  # type: ignore[assignment]
    monkeypatch.setattr(backend, "_ensure_connected", _noop)
    monkeypatch.setattr(backend, "_resolve_message", _resolve)

    out = tmp_path / "out"
    jobs = [backend.download(parse_target(f"@channel:{i}"), out) for i in (1, 2)]
    results = await asyncio.gather(*jobs) if concurrent else [await job for job in jobs]

    assert [r.file_name for r in results] == ["video.mp4", "video_2.mp4"]
    for msg_id, res in zip((1, 2), results, strict=True):
        assert res.file_path.read_bytes() == bytes([msg_id]) * SIZE


def test_end_of_day_covers_a_bare_date_only() -> None:
    noon = parse_date_timestamp("2026-12-31T12:00:00")
    next_day = parse_date_timestamp("2027-01-01")
    assert noon < parse_date_timestamp("2026-12-31", end_of_day=True) < next_day
    assert parse_date_timestamp("2026-12-31T12:00:00", end_of_day=True) == noon
