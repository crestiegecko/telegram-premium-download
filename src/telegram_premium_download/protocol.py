"""Downloader backend protocol and Telegram message link parser."""

from __future__ import annotations

import re
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from .models import (
    AccountStatus,
    DownloadResult,
    DownloadTarget,
    MediaItem,
    ProgressEvent,
)

if TYPE_CHECKING:
    from .backends.destinations import DestinationClaims

ProgressCallback = Callable[[ProgressEvent], None]
AuthPromptCallback = Callable[[str], str]
QrCodeCallback = Callable[[str], None]

_PUBLIC_LINK_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me)/(?!c/)([A-Za-z][A-Za-z0-9_]{3,})/(?:\d+/)?(\d+)(?:\?.*)?$"
)
_PRIVATE_LINK_RE = re.compile(
    r"^(?:https?://)?(?:t\.me|telegram\.me)/c/(\d+)/(?:\d+/)?(\d+)(?:\?.*)?$"
)
_AT_MSG_RE = re.compile(r"^@?([A-Za-z][A-Za-z0-9_]{3,})[:/](\d+)$")
_SAVED_RE = re.compile(r"^(?:me|saved)[:/](\d+)$", re.IGNORECASE)
_NUMERIC_CHAT_RE = re.compile(r"^(-?\d+)[:/](\d+)$")

_RANGE_LINK_RE = re.compile(r"^(.+[:/])(\d+)-(\d+)(?:\?.*)?$")
MAX_TARGET_RANGE_SPAN = 10_000


def parse_target(raw: str) -> DownloadTarget:
    """Parse a Telegram message target string into a structured DownloadTarget.

    Supported formats:
      - ``https://t.me/channel_name/1234`` or ``t.me/channel_name/1234``
      - ``https://t.me/c/1234567890/42`` (private supergroup/channel link)
      - ``@channel_name:1234`` or ``@channel_name/1234``
      - ``me:1234`` or ``saved/1234`` (Saved Messages)
      - ``-1001234567890:42`` (numeric chat_id + message_id)
    """
    text = raw.strip()
    if not text:
        raise ValueError("Download target cannot be empty.")

    if m := _PRIVATE_LINK_RE.match(text):
        channel_id = int(m.group(1))
        msg_id = int(m.group(2))
        return DownloadTarget(
            raw=text,
            kind="private_link",
            channel_id=channel_id,
            chat_ref=int(f"-100{channel_id}"),
            message_id=msg_id,
        )

    if m := _PUBLIC_LINK_RE.match(text):
        username = m.group(1)
        msg_id = int(m.group(2))
        return DownloadTarget(
            raw=text,
            kind="public_link",
            username=username,
            chat_ref=username,
            message_id=msg_id,
        )

    if m := _SAVED_RE.match(text):
        msg_id = int(m.group(1))
        return DownloadTarget(
            raw=text,
            kind="saved_messages",
            chat_ref="me",
            message_id=msg_id,
        )

    if m := _NUMERIC_CHAT_RE.match(text):
        chat_id = int(m.group(1))
        msg_id = int(m.group(2))
        return DownloadTarget(
            raw=text,
            kind="chat_message",
            chat_ref=chat_id,
            message_id=msg_id,
        )

    if m := _AT_MSG_RE.match(text):
        username = m.group(1)
        msg_id = int(m.group(2))
        return DownloadTarget(
            raw=text,
            kind="public_link",
            username=username,
            chat_ref=username,
            message_id=msg_id,
        )

    raise ValueError(
        f"Unsupported target format: {raw!r}. Expected a t.me link "
        "(e.g. https://t.me/channel/123, https://t.me/c/123456/78), "
        "'me:123' for Saved Messages, or '<chat_id>:<msg_id>'."
    )


def expand_target_spec(raw: str) -> list[DownloadTarget]:
    """Parse a single target or an inclusive message-ID range into DownloadTarget(s).

    Supported range formats (inclusive on both ends):
      - ``https://t.me/channel/100-120``
      - ``https://t.me/channel/42/100-120`` (forum topic range)
      - ``https://t.me/c/1234567890/10-25``
      - ``@channel:100-120``
      - ``me:50-60``
      - ``-1001234567890:10-20``
    """
    text = raw.strip()
    if not text:
        raise ValueError("Download target cannot be empty.")

    if m := _RANGE_LINK_RE.match(text):
        prefix, start_s, end_s = m.group(1), m.group(2), m.group(3)
        start_id, end_id = int(start_s), int(end_s)
        if end_id < start_id:
            start_id, end_id = end_id, start_id
        span = end_id - start_id + 1
        if span > MAX_TARGET_RANGE_SPAN:
            raise ValueError(
                f"Target range {raw!r} spans {span} messages (max {MAX_TARGET_RANGE_SPAN}). "
                "Use `tgdl batch --chat ... --min-id ... --max-id ...` for larger ranges."
            )
        # Validate prefix format using the start endpoint first.
        first = parse_target(f"{prefix}{start_id}")
        if span == 1:
            return [first]
        return [first, *(parse_target(f"{prefix}{mid}") for mid in range(start_id + 1, end_id + 1))]

    return [parse_target(text)]


@runtime_checkable
class DownloaderBackend(Protocol):
    """Unified async interface implemented by both TDLib and custom MTProto engines."""

    name: str
    destination_claims: DestinationClaims

    async def start(self) -> None:
        """Start the underlying client / runtime."""
        ...

    async def close(self) -> None:
        """Gracefully close connections and flush state."""
        ...

    async def authorize(
        self,
        *,
        use_qr: bool = False,
        prompt_phone: AuthPromptCallback | None = None,
        prompt_code: AuthPromptCallback | None = None,
        prompt_password: AuthPromptCallback | None = None,
        on_qr_link: QrCodeCallback | None = None,
    ) -> AccountStatus:
        """Ensure the session is authorized, prompting interactively if needed."""
        ...

    async def whoami(self) -> AccountStatus:
        """Return current user account and Premium status without prompting."""
        ...

    async def list_saved_media(self, limit: int = 20) -> list[MediaItem]:
        """List recent downloadable media messages from Saved Messages ('me')."""
        ...

    async def download(
        self,
        target: DownloadTarget,
        output_dir: Path,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
    ) -> DownloadResult:
        """Download media from a resolved target message into output_dir."""
        ...
