"""Backend registry, auto-selection heuristic, and fallback error policy."""

from __future__ import annotations

import asyncio
import errno

from ..config import BackendChoice, BackendName, Settings
from ..protocol import DownloaderBackend

_PERMANENT_ERROR_SUBSTRINGS: tuple[str, ...] = (
    "message not found",
    "message_id_invalid",
    "msg_id_invalid",
    "chat not found",
    "channel_invalid",
    "peer_id_invalid",
    "username_not_occupied",
    "username not found",
    "not accessible",
    "no downloadable media",
    "has no downloadable media",
    "no media",
    "invalid target",
    "unsupported target",
    "missing telegram api credentials",
    "tg_api_id",
    "tg_api_hash",
    "already exists",
    "permission denied",
)

_NON_FALLBACK_ERRNOS: frozenset[int] = frozenset(
    {
        errno.EACCES,
        errno.EPERM,
        errno.EEXIST,
        errno.EISDIR,
        errno.ENOSPC,
        errno.EROFS,
    }
)


def has_tdlib_session(settings: Settings) -> bool:
    """Return True if local TDLib database state exists on disk."""
    td_dir = settings.tdlib_dir
    if not td_dir.is_dir():
        return False
    db_dir = td_dir / "db"
    if (db_dir / "td.binlog").is_file() or (td_dir / "td.binlog").is_file():
        return True
    if any(td_dir.glob("*.binlog")):
        return True
    if db_dir.is_dir() and any(db_dir.glob("*.binlog")):
        return True
    return False


def has_mtproto_session(settings: Settings) -> bool:
    """Return True if a local Kurigram/MTProto `.session` file exists on disk."""
    mt_dir = settings.mtproto_dir
    if not mt_dir.is_dir():
        return False
    return any(p.is_file() for p in mt_dir.glob("*.session"))


def resolve_backend_plan(
    choice: BackendChoice,
    settings: Settings,
    *,
    mtproto_tuned: bool = False,
) -> list[BackendName]:
    """Resolve a user backend choice into an ordered primary + optional fallback plan.

    Rules:
      - Explicit ``"tdlib"`` or ``"mtproto"`` returns ``[choice]``.
      - ``"auto"`` with explicit MTProto tuning flags (``mtproto_tuned=True``)
        prefers ``["mtproto", "tdlib"]`` (or ``["mtproto"]`` if only MTProto
        has local session data while TDLib does not).
      - ``"auto"`` without MTProto tuning inspects local session files:
        if only TDLib has session data on disk, returns ``["tdlib", "mtproto"]``;
        if both, neither, or only MTProto exist, returns ``["mtproto", "tdlib"]``
        (preferring the fastest zero-reset 1×32 engine with automatic TDLib failover).
    """
    if choice in ("tdlib", "mtproto"):
        return [choice]
    if choice != "auto":
        raise ValueError(
            f"Unknown backend choice: {choice!r}. Choose 'auto', 'tdlib', or 'mtproto'."
        )

    tdlib_ready = has_tdlib_session(settings)
    mtproto_ready = has_mtproto_session(settings)

    if mtproto_tuned:
        if mtproto_ready and not tdlib_ready:
            return ["mtproto"]
        return ["mtproto", "tdlib"]

    if tdlib_ready and not mtproto_ready:
        return ["tdlib", "mtproto"]
    return ["mtproto", "tdlib"]


def is_fallback_eligible_error(exc: BaseException) -> bool:
    """Return True if *exc* looks like a transient/engine failure worth failing over.

    Returns False for user interrupts, cancellation, invalid input/config,
    local filesystem permission/collision errors, or permanent Telegram errors
    such as missing messages or messages without downloadable media.
    """
    if isinstance(
        exc,
        (
            KeyboardInterrupt,
            SystemExit,
            asyncio.CancelledError,
            ValueError,
            TypeError,
            FileExistsError,
            PermissionError,
            IsADirectoryError,
        ),
    ):
        return False

    if isinstance(exc, OSError) and exc.errno in _NON_FALLBACK_ERRNOS:
        return False

    # Inspect both str(exc) and optional `.message` attribute (e.g. TdlibError).
    parts = [str(exc)]
    raw_msg = getattr(exc, "message", None)
    if isinstance(raw_msg, str) and raw_msg:
        parts.append(raw_msg)
    combined = " ".join(parts).lower()

    if any(token in combined for token in _PERMANENT_ERROR_SUBSTRINGS):
        return False

    return True


def create_backend(name: BackendName, settings: Settings) -> DownloaderBackend:
    """Instantiate the requested download backend lazily."""
    if name == "tdlib":
        from .tdlib_backend import TdlibBackend

        return TdlibBackend(settings)
    if name == "mtproto":
        from .mtproto_backend import MtprotoBackend

        return MtprotoBackend(settings)
    raise ValueError(f"Unknown backend: {name!r}. Choose 'tdlib' or 'mtproto'.")


__all__ = [
    "create_backend",
    "has_mtproto_session",
    "has_tdlib_session",
    "is_fallback_eligible_error",
    "resolve_backend_plan",
]
