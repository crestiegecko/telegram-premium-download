"""High-speed Python Telegram Premium downloader."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

__version__ = "0.4.0"

__all__ = [
    "AccountStatus",
    "BatchDownloader",
    "BatchQueueStore",
    "BatchRunReport",
    "ChatSummary",
    "DownloadResult",
    "DownloadTarget",
    "ForumTopicInfo",
    "MediaFilter",
    "MediaItem",
    "ProgressEvent",
    "Settings",
    "TelegramDownloader",
    "__version__",
    "expand_target_spec",
    "main",
    "parse_date_timestamp",
    "parse_size_bytes",
    "parse_target",
]

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "AccountStatus": (".models", "AccountStatus"),
    "ChatSummary": (".models", "ChatSummary"),
    "BatchDownloader": (".batch", "BatchDownloader"),
    "BatchQueueStore": (".batch", "BatchQueueStore"),
    "BatchRunReport": (".batch", "BatchRunReport"),
    "DownloadResult": (".models", "DownloadResult"),
    "DownloadTarget": (".models", "DownloadTarget"),
    "ForumTopicInfo": (".models", "ForumTopicInfo"),
    "MediaFilter": (".models", "MediaFilter"),
    "MediaItem": (".models", "MediaItem"),
    "ProgressEvent": (".models", "ProgressEvent"),
    "Settings": (".config", "Settings"),
    "TelegramDownloader": (".sdk", "TelegramDownloader"),
    "expand_target_spec": (".protocol", "expand_target_spec"),
    "parse_date_timestamp": (".config", "parse_date_timestamp"),
    "parse_size_bytes": (".config", "parse_size_bytes"),
    "parse_target": (".protocol", "parse_target"),
}

if TYPE_CHECKING:
    from .batch import BatchDownloader, BatchQueueStore, BatchRunReport
    from .config import Settings, parse_date_timestamp, parse_size_bytes
    from .models import (
        AccountStatus,
        ChatSummary,
        DownloadResult,
        DownloadTarget,
        ForumTopicInfo,
        MediaFilter,
        MediaItem,
        ProgressEvent,
    )
    from .protocol import expand_target_spec, parse_target
    from .sdk import TelegramDownloader


def main(argv: list[str] | None = None) -> None:
    """CLI entry point delegating to :func:`telegram_premium_download.cli.main`."""
    from .cli import main as cli_main

    cli_main(argv)


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    module = importlib.import_module(module_name, __name__)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
