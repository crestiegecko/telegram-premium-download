"""Clean public async Python SDK for ``telegram-premium-download``.

Example::

    import asyncio
    from telegram_premium_download import MediaFilter, TelegramDownloader

    async def main() -> None:
        async with TelegramDownloader(backend="auto") as dl:
            me = await dl.whoami()
            print(me.full_name, me.is_premium)

            res = await dl.download("https://t.me/my_channel/42", output_dir="downloads")
            print(res.file_path, f"{res.average_mbs_decimal:.1f} MB/s")

            report = await dl.download_chat(
                ["@chan_a", "@chan_b"],
                output_dir="downloads",
                media_filter=MediaFilter(include_globs=["*.mp4"], min_size=10_000_000),
                organize_by_chat=True,
                concurrency=6,
            )
            print(report.stats)

    asyncio.run(main())
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Literal, overload

from . import backends
from .backends.destinations import DestinationClaims
from .batch import (
    BatchDownloader,
    BatchProgressCallback,
    BatchQueueStore,
    BatchRunReport,
)
from .config import BackendChoice, BackendName, Settings
from .models import (
    AccountStatus,
    ChatSummary,
    DownloadResult,
    DownloadTarget,
    ForumTopicInfo,
    MediaFilter,
    MediaItem,
)
from .protocol import (
    DownloaderBackend,
    ProgressCallback,
    expand_target_spec,
    parse_target,
)

log = logging.getLogger(__name__)

_VALID_BACKEND_CHOICES: tuple[BackendChoice, ...] = ("auto", "mtproto", "tdlib")


def _supports_kwarg(fn: Any, name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    if name in sig.parameters:
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())


def _default_source_label(chat_ref: str | int, topic_ref: str | int | None = None) -> str:
    """Derive a clean relative folder label when a backend does not populate ``source_label``."""
    url_topic: str | None = None
    if isinstance(chat_ref, int):
        base = str(chat_ref)
    else:
        raw = chat_ref.strip().split("?", 1)[0].rstrip("/")
        low = raw.lower()
        if low in ("me", "saved"):
            base = "saved"
        elif raw.startswith(("https://t.me/c/", "http://t.me/c/", "t.me/c/")):
            parts = raw.split("/c/", 1)[1].split("/")
            base = f"-100{parts[0]}"
            if topic_ref is None and len(parts) >= 2 and parts[1].isdigit():
                url_topic = parts[1]
        elif raw.startswith(("https://t.me/", "http://t.me/", "t.me/")):
            parts = raw.split("t.me/", 1)[1].split("/")
            base = parts[0].lstrip("@") or "chat"
            if topic_ref is None and len(parts) >= 2 and parts[1].isdigit():
                url_topic = parts[1]
        else:
            base = raw.lstrip("@") or "chat"

    effective_topic = topic_ref if topic_ref is not None else url_topic
    if effective_topic is not None and str(effective_topic).strip():
        return f"{base}/{str(effective_topic).strip()}"
    return base


def _album_item_filename(filename: str | None, index: int, total: int) -> str | None:
    """Avoid overwriting earlier album items if the caller passed a custom filename."""
    if not filename or total <= 1:
        return filename
    p = Path(filename)
    if p.suffix:
        return f"{p.stem}_{index}{p.suffix}"
    return f"{filename}_{index}"


def _pair_chats_and_topics(
    chats: str | int | Sequence[str | int],
    topics: str | int | Sequence[str | int | None] | None,
) -> list[tuple[str | int, str | int | None]]:
    """Resolve chat/topic arguments into concrete ``(chat, topic)`` scan pairs."""
    if isinstance(chats, (str, int)):
        chat_list: list[str | int] = [chats]
    else:
        chat_list = list(chats)
    if not chat_list:
        raise ValueError("At least one chat must be provided to download_chat().")

    if topics is None:
        return [(c, None) for c in chat_list]
    if isinstance(topics, (str, int)):
        return [(c, topics) for c in chat_list]

    topic_list = list(topics)
    if not topic_list:
        return [(c, None) for c in chat_list]
    if len(chat_list) == 1:
        return [(chat_list[0], t) for t in topic_list]
    if len(topic_list) == 1:
        return [(c, topic_list[0]) for c in chat_list]
    if len(chat_list) == len(topic_list):
        return list(zip(chat_list, topic_list, strict=True))

    raise ValueError(
        f"Cannot pair {len(chat_list)} chats with {len(topic_list)} topics. "
        "Pass 1 chat with N topics, N chats with 1 topic, or equal numbers of chats and topics."
    )


class TelegramDownloader:
    """High-level async Python SDK for fast Telegram Premium downloads.

    Supports single-file and album downloads, concurrent range/batch downloads,
    forum topic discovery, filtered chat/channel scanning, SQLite-backed resumable
    batch queues, and automatic transient failover when ``backend="auto"``.
    """

    def __init__(
        self,
        *,
        api_id: int | None = None,
        api_hash: str | None = None,
        backend: BackendChoice = "auto",
        settings: Settings | None = None,
        data_dir: Path | str | None = None,
        download_dir: Path | str | None = None,
        connections: int | None = None,
        pipeline: int | None = None,
        chunk_size: int | None = None,
    ) -> None:
        if backend not in _VALID_BACKEND_CHOICES:
            raise ValueError(
                f"Unknown backend choice: {backend!r}. Choose 'auto', 'mtproto', or 'tdlib'."
            )

        overrides: dict[str, Any] = {}
        if api_id is not None:
            overrides["api_id"] = api_id
        if api_hash is not None:
            overrides["api_hash"] = api_hash
        if data_dir is not None:
            overrides["data_dir"] = Path(data_dir)
        if download_dir is not None:
            overrides["download_dir"] = Path(download_dir)
        if connections is not None:
            overrides["mtproto_connections"] = connections
        if pipeline is not None:
            overrides["mtproto_pipeline"] = pipeline
        if chunk_size is not None:
            overrides["mtproto_chunk_size"] = chunk_size

        if settings is not None:
            if overrides:
                self.settings = Settings.model_validate({**settings.model_dump(), **overrides})
            else:
                self.settings = settings.model_copy()
        else:
            self.settings = Settings(**overrides)

        self.backend_choice: BackendChoice = backend
        self._mtproto_tuned: bool = any(v is not None for v in (connections, pipeline, chunk_size))

        self._plan: list[BackendName] = []
        self._primary: DownloaderBackend | None = None
        self._fallback: DownloaderBackend | None = None
        self._fallback_started: bool = False
        self._fallback_lock: asyncio.Lock | None = None
        self._started: bool = False
        self._claims = DestinationClaims()

    def _create_backend(self, name: BackendName) -> DownloaderBackend:
        """Create a backend that shares this session's output-path claims with its failover peer."""
        backend = backends.create_backend(name, self.settings)
        backend.destination_claims = self._claims
        return backend

    @property
    def is_started(self) -> bool:
        """Whether the underlying primary backend has been started."""
        return self._started

    @property
    def active_backend(self) -> str | None:
        """Name of the currently active primary backend, or ``None`` if not started."""
        return self._primary.name if self._primary is not None else None

    async def start(self) -> None:
        """Resolve backend plan and start the primary download engine."""
        if self._started and self._primary is not None:
            return

        self._plan = backends.resolve_backend_plan(
            self.backend_choice,
            self.settings,
            mtproto_tuned=self._mtproto_tuned,
        )
        primary = self._create_backend(self._plan[0])
        try:
            await primary.start()
        except Exception as exc:
            try:
                await primary.close()
            except Exception:
                pass
            if (
                self.backend_choice == "auto"
                and len(self._plan) > 1
                and backends.is_fallback_eligible_error(exc)
            ):
                log.warning(
                    "Primary backend %s failed to start (%s); failing over to %s",
                    self._plan[0],
                    exc,
                    self._plan[1],
                )
                secondary = self._create_backend(self._plan[1])
                await secondary.start()
                self._primary = secondary
                self._plan = [self._plan[1]]
            else:
                raise
        else:
            self._primary = primary

        self._fallback = None
        self._fallback_started = False
        self._fallback_lock = asyncio.Lock()
        self._started = True

    async def close(self) -> None:
        """Gracefully close any started primary and fallback backends."""
        fallback = self._fallback
        fallback_started = self._fallback_started
        primary = self._primary

        self._fallback = None
        self._fallback_started = False
        self._primary = None
        self._started = False
        self._plan = []
        self._fallback_lock = None

        errors: list[Exception] = []
        if fallback is not None and fallback_started:
            try:
                await fallback.close()
            except Exception as exc:
                errors.append(exc)
        if primary is not None:
            try:
                await primary.close()
            except Exception as exc:
                errors.append(exc)
        if errors:
            raise errors[0]

    async def __aenter__(self) -> TelegramDownloader:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def _ensure_started(self) -> DownloaderBackend:
        if not self._started or self._primary is None:
            await self.start()
        assert self._primary is not None
        return self._primary

    async def _ensure_fallback(self) -> DownloaderBackend | None:
        if self.backend_choice != "auto" or len(self._plan) < 2:
            return None
        if self._fallback_lock is None:
            self._fallback_lock = asyncio.Lock()
        async with self._fallback_lock:
            if self._fallback is not None and self._fallback_started:
                return self._fallback
            if self._fallback is None:
                self._fallback = self._create_backend(self._plan[1])
            await self._fallback.start()
            self._fallback_started = True
            return self._fallback

    async def whoami(self) -> AccountStatus:
        """Return authenticated Telegram account info and Premium status."""
        primary = await self._ensure_started()
        return await primary.whoami()

    async def list_chats(self, limit: int = 50) -> list[ChatSummary]:
        """List accessible Telegram chats, channels, groups, and Saved Messages."""
        primary = await self._ensure_started()
        list_fn = getattr(primary, "list_chats", None)
        if not callable(list_fn):
            raise NotImplementedError(f"Backend {primary.name!r} does not support listing chats.")
        return await list_fn(limit=limit)

    async def list_topics(self, chat: str | int) -> list[ForumTopicInfo]:
        """List Forum Topics inside a Telegram supergroup."""
        primary = await self._ensure_started()
        list_fn = getattr(primary, "list_forum_topics", None)
        if not callable(list_fn):
            raise NotImplementedError(
                f"Backend {primary.name!r} does not support listing forum topics."
            )
        return await list_fn(chat)

    async def list_media(
        self,
        chat: str | int = "me",
        *,
        topic: str | int | None = None,
        min_id: int | None = None,
        max_id: int | None = None,
        limit: int | None = None,
        media_filter: MediaFilter | None = None,
        on_page: Callable[[list[MediaItem]], None] | None = None,
    ) -> list[MediaItem]:
        """Scan downloadable media messages from a chat, channel, or forum topic."""
        primary = await self._ensure_started()
        list_fn = getattr(primary, "list_chat_media", None)
        if callable(list_fn):
            supports_filter = _supports_kwarg(list_fn, "media_filter")
            supports_on_page = _supports_kwarg(list_fn, "on_page")
            kwargs: dict[str, Any] = {}

            if _supports_kwarg(list_fn, "min_id"):
                kwargs["min_id"] = min_id
            if _supports_kwarg(list_fn, "max_id"):
                kwargs["max_id"] = max_id
            if _supports_kwarg(list_fn, "limit"):
                # Avoid premature backend truncation when filtering client-side.
                kwargs["limit"] = (
                    None
                    if (media_filter is not None and media_filter.is_active and not supports_filter)
                    else limit
                )
            if topic is not None:
                if _supports_kwarg(list_fn, "topic"):
                    kwargs["topic"] = topic
                else:
                    raise NotImplementedError(
                        f"Backend {primary.name!r} does not support topic filtering."
                    )
            if (
                media_filter is not None
                and media_filter.media_types
                and _supports_kwarg(list_fn, "media_types")
            ):
                kwargs["media_types"] = media_filter.media_types
            if media_filter is not None and supports_filter:
                kwargs["media_filter"] = media_filter
            if on_page is not None and supports_on_page:
                kwargs["on_page"] = on_page

            items: list[MediaItem] = await list_fn(chat, **kwargs)
            if media_filter is not None and not supports_filter:
                items = [it for it in items if media_filter.matches(it)]
                if limit is not None:
                    items = items[:limit]
            if on_page is not None and not supports_on_page and items:
                on_page(items)
            return items

        if isinstance(chat, str) and chat.strip().lower() in ("me", "saved"):
            items = await primary.list_saved_media(limit=limit or 20)
            if media_filter is not None:
                items = [it for it in items if media_filter.matches(it)]
            if limit is not None:
                items = items[:limit]
            if on_page is not None and items:
                on_page(items)
            return items

        raise NotImplementedError(
            f"Backend {primary.name!r} does not support scanning chat {chat!r}."
        )

    async def _download_single(
        self,
        target: DownloadTarget,
        dest_dir: Path,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        resume: bool | None = None,
    ) -> DownloadResult:
        primary = await self._ensure_started()
        dl_kwargs: dict[str, Any] = {
            "filename": filename,
            "on_progress": on_progress,
            "overwrite": overwrite,
        }
        if resume is not None and _supports_kwarg(primary.download, "resume"):
            dl_kwargs["resume"] = resume

        try:
            return await primary.download(target, dest_dir, **dl_kwargs)
        except Exception as primary_exc:
            if (
                self.backend_choice == "auto"
                and len(self._plan) > 1
                and backends.is_fallback_eligible_error(primary_exc)
            ):
                log.warning(
                    "Primary backend %s failed on %s (%s); failing over to %s",
                    primary.name,
                    target.raw,
                    primary_exc,
                    self._plan[1],
                )
                fallback = await self._ensure_fallback()
                if fallback is not None:
                    fb_kwargs: dict[str, Any] = {
                        "filename": filename,
                        "on_progress": on_progress,
                        "overwrite": overwrite,
                    }
                    if resume is not None and _supports_kwarg(fallback.download, "resume"):
                        fb_kwargs["resume"] = resume
                    fb_res = await fallback.download(target, dest_dir, **fb_kwargs)
                    fb_res.extra.setdefault("fallback_from", primary.name)
                    return fb_res
            raise

    @overload
    async def download(
        self,
        target: str | DownloadTarget,
        output_dir: Path | str | None = None,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        resume: bool | None = None,
        album: Literal[False] = False,
    ) -> DownloadResult: ...

    @overload
    async def download(
        self,
        target: str | DownloadTarget,
        output_dir: Path | str | None = None,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        resume: bool | None = None,
        album: Literal[True],
    ) -> list[DownloadResult]: ...

    async def download(
        self,
        target: str | DownloadTarget,
        output_dir: Path | str | None = None,
        *,
        filename: str | None = None,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        resume: bool | None = None,
        album: bool = False,
    ) -> DownloadResult | list[DownloadResult]:
        """Download a single Telegram message (or full media album when ``album=True``)."""
        parsed = target if isinstance(target, DownloadTarget) else parse_target(target)
        dest_dir = Path(output_dir) if output_dir is not None else self.settings.download_dir
        dest_dir.mkdir(parents=True, exist_ok=True)

        if not album:
            return await self._download_single(
                parsed,
                dest_dir,
                filename=filename,
                on_progress=on_progress,
                overwrite=overwrite,
                resume=resume,
            )

        primary = await self._ensure_started()
        expand_fn = getattr(primary, "expand_media_group", None)
        if callable(expand_fn):
            expanded = await expand_fn(parsed) or [parsed]
        else:
            expanded = [parsed]

        results: list[DownloadResult] = []
        total = len(expanded)
        for idx, member in enumerate(expanded, start=1):
            item_name = _album_item_filename(filename, idx, total)
            res = await self._download_single(
                member,
                dest_dir,
                filename=item_name,
                on_progress=on_progress,
                overwrite=overwrite,
                resume=resume,
            )
            results.append(res)
        return results

    async def download_many(
        self,
        targets: Sequence[str | DownloadTarget],
        output_dir: Path | str | None = None,
        *,
        concurrency: int = 4,
        on_progress: ProgressCallback | None = None,
        overwrite: bool = True,
        resume: bool | None = None,
        continue_on_error: bool = True,
    ) -> list[DownloadResult]:
        """Expand message targets/ranges and download them concurrently over one warm backend."""
        expanded: list[DownloadTarget] = []
        for raw in targets:
            if isinstance(raw, DownloadTarget):
                expanded.append(raw)
            else:
                expanded.extend(expand_target_spec(raw))

        if not expanded:
            return []

        dest_dir = Path(output_dir) if output_dir is not None else self.settings.download_dir
        dest_dir.mkdir(parents=True, exist_ok=True)

        # Warm the primary backend once before launching concurrent tasks.
        await self._ensure_started()
        sem = asyncio.Semaphore(max(1, int(concurrency)))

        async def _run_one(item: DownloadTarget) -> DownloadResult | None:
            async with sem:
                try:
                    return await self._download_single(
                        item,
                        dest_dir,
                        filename=None,
                        on_progress=on_progress,
                        overwrite=overwrite,
                        resume=resume,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if continue_on_error:
                        log.warning("download_many skipped failed target %s: %s", item.raw, exc)
                        return None
                    raise

        tasks = [asyncio.create_task(_run_one(t)) for t in expanded]
        try:
            gathered = await asyncio.gather(*tasks)
        except BaseException:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

        return [res for res in gathered if res is not None]

    async def download_chat(
        self,
        chats: str | int | Sequence[str | int],
        output_dir: Path | str | None = None,
        *,
        topics: str | int | Sequence[str | int | None] | None = None,
        job: str = "sdk_batch",
        state_db: Path | str | None = None,
        concurrency: int = 4,
        media_filter: MediaFilter | None = None,
        min_id: int | None = None,
        max_id: int | None = None,
        limit: int | None = None,
        organize_by_chat: bool = False,
        dedupe_names: bool = True,
        skip_existing: bool = True,
        on_progress: BatchProgressCallback | None = None,
    ) -> BatchRunReport:
        """Scan one or more chats/topics and download all matching media via SQLite batch queue."""
        scan_pairs = _pair_chats_and_topics(chats, topics)
        dest_dir = Path(output_dir) if output_dir is not None else self.settings.download_dir
        db_path = (
            Path(state_db) if state_db is not None else (self.settings.data_dir / "batch_jobs.db")
        )

        primary = await self._ensure_started()

        fb_for_batch: DownloaderBackend | None = None
        if self.backend_choice == "auto" and len(self._plan) > 1:
            # Close any previously opened SDK fallback so BatchDownloader owns a clean lifecycle.
            if self._fallback is not None and self._fallback_started:
                await self._fallback.close()
                self._fallback = None
                self._fallback_started = False
            fb_for_batch = self._create_backend(self._plan[1])

        source_desc = ", ".join(f"{c}/{t}" if t is not None else str(c) for c, t in scan_pairs)

        with BatchQueueStore(db_path) as store:
            store.ensure_run(
                job,
                source=source_desc,
                backend=primary.name,
                output_dir=dest_dir,
            )

            for chat_ref, topic_ref in scan_pairs:
                default_label = _default_source_label(chat_ref, topic_ref)

                def _enqueue_page(
                    page: list[MediaItem],
                    _label: str = default_label,
                ) -> None:
                    for it in page:
                        if not it.source_label:
                            it.source_label = _label
                    store.enqueue_media_items(job, page)

                discovered = await self.list_media(
                    chat_ref,
                    topic=topic_ref,
                    min_id=min_id,
                    max_id=max_id,
                    limit=limit,
                    media_filter=media_filter,
                    on_page=_enqueue_page,
                )
                if discovered:
                    _enqueue_page(discovered)

            runner = BatchDownloader(
                primary,
                store,
                run_id=job,
                output_dir=dest_dir,
                concurrency=concurrency,
                skip_existing=skip_existing,
                dedupe_names=dedupe_names,
                organize_by_chat=organize_by_chat,
                fallback_backend=fb_for_batch,
                on_progress=on_progress,
            )
            return await runner.run()


__all__ = ["TelegramDownloader"]
