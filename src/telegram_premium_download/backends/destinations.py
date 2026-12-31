"""Collision-free output paths shared by the download backends.

Telegram file names are not unique: two messages in one range can both carry a
``video.mp4``. Without coordination the second download replaces the first, and two
concurrent downloads interleave their writes in the same ``.tgdl.part`` file.
"""

from __future__ import annotations

import os
import unicodedata
from pathlib import Path

from ..models import DownloadTarget


def _path_key(path: Path) -> str:
    """Normalize *path* so names that collide on APFS/NTFS (case, Unicode form) compare equal."""
    return unicodedata.normalize("NFC", os.path.abspath(path)).casefold()


class DestinationClaims:
    """Tracks which message owns each output path for the lifetime of a download session.

    The first message to use a name keeps it. A different message with the same name gets
    ``<stem>_<message_id><suffix>``. Repeat downloads of one message (retries, resume,
    backend failover) always resolve to the same path.
    """

    def __init__(self) -> None:
        self._owners: dict[str, tuple[str, int]] = {}

    def claim(
        self,
        output_dir: Path,
        file_name: str,
        target: DownloadTarget,
        *,
        explicit_name: bool = False,
    ) -> Path:
        """Reserve and return the output path for *target*.

        Names the caller chose (``explicit_name=True``) are recorded but never changed.
        """
        owner = (str(target.chat_ref).lstrip("@").casefold(), target.message_id)
        base = Path(output_dir) / file_name
        if explicit_name:
            self._owners.setdefault(_path_key(base), owner)
            return base

        candidate = base
        attempt = 0
        while self._owners.setdefault(_path_key(candidate), owner) != owner:
            attempt += 1
            tag = f"{target.message_id}" if attempt == 1 else f"{target.message_id}_{attempt}"
            candidate = base.with_name(f"{base.stem}_{tag}{base.suffix}")
        return candidate


__all__ = ["DestinationClaims"]
