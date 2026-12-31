"""Configuration management for telegram-premium-download."""

from __future__ import annotations

import datetime
import re
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

BackendName = Literal["tdlib", "mtproto"]
BackendChoice = Literal["tdlib", "mtproto", "auto"]

USER_CONFIG_ENV = Path.home() / ".config" / "tgdl" / ".env"
USER_DATA_DIR = Path.home() / ".local" / "share" / "tgdl"

_SIZE_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([KMGT]i?B?|[B])?\s*$", re.IGNORECASE)
_SIZE_MULTIPLIERS: dict[str, int] = {
    "": 1,
    "b": 1,
    "k": 1024,
    "kb": 1_000,
    "kib": 1024,
    "m": 1024**2,
    "mb": 1_000_000,
    "mib": 1024**2,
    "g": 1024**3,
    "gb": 1_000_000_000,
    "gib": 1024**3,
    "t": 1024**4,
    "tb": 1_000_000_000_000,
    "tib": 1024**4,
}


def parse_size_bytes(raw: str) -> int:
    """Parse a human-readable size string (e.g. ``'50MB'``, ``'1.5GiB'``, ``'512K'``) to bytes."""
    m = _SIZE_RE.match(raw)
    if not m:
        raise ValueError(
            f"Invalid size value {raw!r}. Use bytes or units like '500KB', '50MB', '1.5GiB', '2GB'."
        )
    amount = float(m.group(1))
    unit = (m.group(2) or "").lower()
    mult = _SIZE_MULTIPLIERS.get(unit)
    if mult is None:
        raise ValueError(f"Unsupported size unit in {raw!r}.")
    return int(amount * mult)


def parse_date_timestamp(raw: str, *, end_of_day: bool = False) -> float:
    """Parse an ISO-8601 date/datetime string (e.g. ``'2026-01-01'``) to a UTC Unix timestamp.

    With ``end_of_day=True`` a bare date means its last moment, so an upper bound such as
    ``MediaFilter.before`` includes the whole day. Values with a time are unaffected.
    """
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(
            f"Invalid date {raw!r}. Expected ISO format like '2026-01-15' or '2026-01-15T12:00:00'."
        ) from exc
    if end_of_day and "T" not in text.upper() and " " not in text:
        dt = datetime.datetime.combine(dt, datetime.time.max)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.UTC)
    return dt.timestamp()


def default_data_dir() -> Path:
    """Return `.tgdl_data` for project-local use, or `~/.local/share/tgdl` for global installs."""
    local_dir = Path(".tgdl_data")
    if local_dir.exists() or Path(".env").exists():
        return local_dir
    if USER_CONFIG_ENV.exists() or USER_DATA_DIR.exists():
        return USER_DATA_DIR
    return local_dir


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables, `~/.config/tgdl/.env`, and `./.env`."""

    model_config = SettingsConfigDict(
        env_prefix="TG_",
        env_file=(USER_CONFIG_ENV, ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    api_id: int | None = Field(default=None, description="Telegram API ID from my.telegram.org")
    api_hash: str | None = Field(default=None, description="Telegram API hash from my.telegram.org")

    data_dir: Path = Field(
        default_factory=default_data_dir,
        description="State directory for TDLib database, MTProto sessions, and SQLite batch queues",
    )
    download_dir: Path = Field(
        default=Path("downloads"),
        description="Default output directory for downloaded files",
    )
    default_backend: BackendChoice = Field(
        default="auto",
        description="Default download engine ('auto', 'mtproto', or 'tdlib')",
    )

    # TDLib tuning & resilience
    tdlib_log_verbosity: int = Field(default=0, ge=0, le=5)
    tdlib_auto_restart_premium: bool = Field(
        default=True,
        description=(
            "Automatically restart TDLib once after fresh Premium login so "
            "NetQueryDispatcher (8 sessions) & FileDownloadManager (16 MiB window) activate."
        ),
    )
    tdlib_stall_timeout: float = Field(
        default=20.0,
        ge=3.0,
        le=300.0,
        description="Seconds with zero bytes before TDLib watchdog restarts an active download",
    )
    tdlib_max_stalls: int = Field(
        default=3,
        ge=0,
        le=10,
        description="Maximum stall-recovery restarts per TDLib download",
    )

    # Custom MTProto engine tuning & resilience
    mtproto_connections: int = Field(
        default=1,
        ge=1,
        le=16,
        description="Parallel TCP connections to media_only DC per download (1 avoids DC auth-key resets)",
    )
    mtproto_pipeline: int = Field(
        default=32,
        ge=1,
        le=64,
        description="Max in-flight upload.getFile requests pipelined per TCP connection (32 × 512 KiB = 16 MiB window)",
    )
    mtproto_chunk_size: int = Field(
        default=512 * 1024,
        description="upload.getFile chunk size in bytes (power of 2, 4 KiB..1 MiB; 512 KiB optimal)",
    )
    mtproto_use_media_dc: bool = Field(
        default=True,
        description="Target dcOption.media_only endpoints to bypass ~5 MiB/s regular-DC cap",
    )
    mtproto_allow_cdn: bool = Field(
        default=True,
        description="Allow Telegram CDN redirects (upload.getCdnFile) with SHA-256 verification",
    )
    mtproto_obfuscated: bool = Field(
        default=True,
        description="Use lock-safe FastTCPAbridgedO (Obfuscated2 + 4 MiB StreamReader + SO_RCVBUF)",
    )
    mtproto_adaptive_window: bool = Field(
        default=True,
        description="Enable burst-deduplicated AIMD concurrency control",
    )
    mtproto_hedging: bool = Field(
        default=True,
        description="Enable hedged tail & blackhole chunk requests across distinct healthy sockets",
    )
    mtproto_resume: bool = Field(
        default=True,
        description="Persist crash-safe .tgdl.part + .tgdl.state.json checkpoints for resume",
    )
    mtproto_stream_limit: int = Field(
        default=4 * 1024 * 1024,
        ge=256 * 1024,
        le=16 * 1024 * 1024,
        description="asyncio.StreamReader high-water buffer limit in bytes (avoids 64 KiB pauses)",
    )
    mtproto_rcvbuf: int = Field(
        default=4 * 1024 * 1024,
        ge=256 * 1024,
        le=16 * 1024 * 1024,
        description="TCP SO_RCVBUF socket buffer size in bytes (4 MiB for 1 Gbps+ BDP)",
    )

    @field_validator("mtproto_chunk_size")
    @classmethod
    def _validate_chunk_size(cls, value: int) -> int:
        if value < 4096 or value > 1048576 or (1048576 % value != 0):
            raise ValueError(
                "mtproto_chunk_size must be a power-of-2 divisor of 1048576 "
                "between 4096 (4 KiB) and 1048576 (1 MiB)"
            )
        return value

    def require_credentials(self) -> tuple[int, str]:
        """Return validated (api_id, api_hash) or raise a helpful ValueError."""
        if not self.api_id or not self.api_hash:
            raise ValueError(
                "Missing Telegram API credentials. Set TG_API_ID and TG_API_HASH in your "
                "environment or .env file (get them at https://my.telegram.org/apps)."
            )
        return self.api_id, self.api_hash

    @property
    def tdlib_dir(self) -> Path:
        return self.data_dir / "tdlib"

    @property
    def mtproto_dir(self) -> Path:
        return self.data_dir / "mtproto"
