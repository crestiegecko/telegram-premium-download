"""Typer CLI (`tgdl`) for high-speed Telegram Premium media downloads and benchmarking."""

from __future__ import annotations

import asyncio
import ctypes
import importlib
import importlib.metadata
import inspect
import json
import logging
import os
import platform
import shutil
import sys
import tempfile
import time
from collections.abc import Coroutine, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import typer
from pydantic import ValidationError
from rich.console import Console
from rich.markup import escape as rich_escape
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeRemainingColumn,
)
from rich.prompt import Prompt
from rich.table import Table

from . import __version__, backends
from .config import (
    USER_CONFIG_ENV,
    USER_DATA_DIR,
    BackendChoice,
    BackendName,
    Settings,
    parse_date_timestamp,
    parse_size_bytes,
)
from .models import (
    AccountStatus,
    BenchmarkComparison,
    DownloadResult,
    DownloadTarget,
    ForumTopicInfo,
    MediaFilter,
    MediaItem,
    ProgressEvent,
)
from .progress import (
    MB_DECIMAL,
    MIB,
    BatchProgressDisplay,
    DownloadProgressDisplay,
    format_bytes,
    format_speed_mbs,
    render_account_status,
    render_batch_run_report,
    render_batch_summary,
    render_benchmark_table,
    render_download_summary,
    render_dry_run_preview,
    render_media_table,
    render_qr_terminal,
    render_topics_table,
)
from .protocol import DownloaderBackend, ProgressCallback, expand_target_spec, parse_target

GOAL_MBS = 16.0
_VALID_BACKENDS: tuple[BackendName, ...] = ("tdlib", "mtproto")
_VALID_BACKEND_CHOICES: tuple[BackendChoice, ...] = ("tdlib", "mtproto", "auto")
_NOISY_BACKEND_LOGGERS: tuple[str, ...] = (
    "pyrogram.connection.transport.tcp.tcp",
    "pyrogram.session.session",
    "pyrogram.connection.connection",
)

app = typer.Typer(
    name="tgdl",
    help=(
        "High-speed Telegram Premium media downloader with dual backends:\n"
        "  • auto    — Smart backend selection with automatic transient failover\n"
        "  • tdlib   — Official C++ TDLib (8-conn media_only pool, 16 MiB window)\n"
        "  • mtproto — Custom pipelined media_only Kurigram + kuricrypt engine"
    ),
    rich_markup_mode="rich",
    add_completion=False,
)


def _console() -> Console:
    return Console()


def _err_console() -> Console:
    return Console(stderr=True)


def _run_async[T](coro: Coroutine[Any, Any, T]) -> T:
    """Execute an async coroutine on ``uvloop`` when available, else ``asyncio``."""
    try:
        import uvloop
    except ImportError:
        return asyncio.run(coro)
    return uvloop.run(coro)


@contextmanager
def _suppress_noisy_backend_logs() -> Iterator[None]:
    """Temporarily raise noisy Pyrogram transport/session loggers to CRITICAL.

    Prevents transient socket reset logs (e.g. ``Send failed: ConnectionResetError``)
    from corrupting active Rich progress bars, and restores exact previous log
    levels on exit.
    """
    previous_levels: list[tuple[logging.Logger, int]] = []
    for logger_name in _NOISY_BACKEND_LOGGERS:
        logger = logging.getLogger(logger_name)
        previous_levels.append((logger, logger.level))
        logger.setLevel(logging.CRITICAL)
    try:
        yield
    finally:
        for logger, prev_level in previous_levels:
            logger.setLevel(prev_level)


def _parse_backend_choice(name: str | None, settings: Settings) -> BackendChoice:
    raw = (name or settings.default_backend).strip().lower()
    if raw not in _VALID_BACKEND_CHOICES:
        raise typer.BadParameter(
            f"Unsupported backend {raw!r}. Choose one of: {', '.join(_VALID_BACKEND_CHOICES)}."
        )
    return cast(BackendChoice, raw)


def _parse_backend(name: str | None, settings: Settings) -> BackendName:
    raw = (name or settings.default_backend).strip().lower()
    if raw == "auto":
        return backends.resolve_backend_plan("auto", settings)[0]
    if raw not in _VALID_BACKENDS:
        raise typer.BadParameter(
            f"Unsupported backend {raw!r}. Choose one of: {', '.join(_VALID_BACKENDS)}."
        )
    return cast(BackendName, raw)


def _parse_auth_backends(name: str | None, settings: Settings) -> list[BackendName]:
    raw = (name or settings.default_backend).strip().lower()
    if raw == "both":
        return ["tdlib", "mtproto"]
    return [_parse_backend(raw, settings)]


def _parse_backends_csv(spec: str) -> list[BackendName]:
    selected: list[BackendName] = []
    for part in spec.split(","):
        token = part.strip().lower()
        if not token:
            continue
        if token not in _VALID_BACKENDS:
            raise typer.BadParameter(
                f"Unsupported backend {token!r} in --backends. "
                f"Valid choices: {', '.join(_VALID_BACKENDS)}."
            )
        backend_name = cast(BackendName, token)
        if backend_name not in selected:
            selected.append(backend_name)
    if not selected:
        raise typer.BadParameter("--backends must specify at least one backend (tdlib, mtproto).")
    return selected


def _build_settings(
    *,
    connections: int | None = None,
    pipeline: int | None = None,
    chunk_kb: int | None = None,
    no_media_dc: bool = False,
    no_cdn: bool = False,
    no_obfuscated: bool = False,
    no_hedging: bool = False,
    no_adaptive: bool = False,
    resume: bool | None = None,
) -> Settings:
    base = Settings()
    updates: dict[str, Any] = {}
    if connections is not None:
        updates["mtproto_connections"] = connections
    if pipeline is not None:
        updates["mtproto_pipeline"] = pipeline
    if chunk_kb is not None:
        updates["mtproto_chunk_size"] = chunk_kb * 1024
    if no_media_dc:
        updates["mtproto_use_media_dc"] = False
    if no_cdn:
        updates["mtproto_allow_cdn"] = False
    if no_obfuscated:
        updates["mtproto_obfuscated"] = False
    if no_hedging:
        updates["mtproto_hedging"] = False
    if no_adaptive:
        updates["mtproto_adaptive_window"] = False
    if resume is not None:
        updates["mtproto_resume"] = resume

    if not updates:
        return base

    try:
        merged = base.model_dump()
        merged.update(updates)
        return Settings.model_validate(merged)
    except ValidationError as exc:
        messages = "; ".join(err["msg"] for err in exc.errors())
        raise typer.BadParameter(f"Invalid configuration override: {messages}") from exc


def _supports_kwarg(fn: Any, name: str) -> bool:
    """Return True if *fn* accepts keyword argument *name* (or ``**kwargs``)."""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    if name in sig.parameters:
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())


def _build_download_kwargs(
    backend: DownloaderBackend,
    *,
    filename: str | None,
    on_progress: ProgressCallback | None,
    overwrite: bool,
    no_cache: bool,
    resume: bool | None = None,
) -> dict[str, Any]:
    """Build kwargs for ``backend.download`` safely inspecting optional parameters."""
    kwargs: dict[str, Any] = {
        "filename": filename,
        "on_progress": on_progress,
        "overwrite": overwrite,
    }
    if no_cache and _supports_kwarg(backend.download, "no_cache"):
        kwargs["no_cache"] = True
    if resume is not None and _supports_kwarg(backend.download, "resume"):
        kwargs["resume"] = resume
    return kwargs


def _require_credentials_or_exit(settings: Settings, console: Console) -> tuple[int, str]:
    try:
        return settings.require_credentials()
    except ValueError as exc:
        console.print(
            Panel(
                f"[bold red]{exc}[/bold red]\n\n"
                "Quick fix:\n"
                "  1. [cyan]cp .env.example .env[/cyan]  "
                f"(or global [cyan]{USER_CONFIG_ENV}[/cyan])\n"
                "  2. Set [bold]TG_API_ID[/bold] and [bold]TG_API_HASH[/bold] in [cyan].env[/cyan]\n"
                "  3. Re-run [cyan]tgdl doctor[/cyan] to verify.",
                title="Missing Telegram API Credentials",
                border_style="red",
            )
        )
        raise typer.Exit(code=1) from exc


def _parse_target_or_exit(raw_target: str, console: Console) -> DownloadTarget:
    try:
        return parse_target(raw_target)
    except ValueError as exc:
        console.print(f"[bold red]Invalid target:[/bold red] {exc}")
        raise typer.Exit(code=2) from exc


def _expand_target_or_exit(raw_target: str, console: Console) -> list[DownloadTarget]:
    try:
        return expand_target_spec(raw_target)
    except ValueError as exc:
        console.print(f"[bold red]Invalid target:[/bold red] {exc}")
        raise typer.Exit(code=2) from exc


def _load_targets_or_exit(
    targets: list[str] | None,
    from_file: Path | None,
    filename: str | None,
    console: Console,
) -> list[DownloadTarget]:
    """Combine positional targets + optional `--from-file` list, expand ranges, deduplicate, and validate."""
    raw_items: list[str] = []
    if targets:
        raw_items.extend(targets)

    if from_file is not None:
        if not from_file.is_file():
            console.print(f"[bold red]Target file not found:[/bold red] {from_file}")
            raise typer.Exit(code=2)
        try:
            text = from_file.read_text(encoding="utf-8")
        except OSError as exc:
            console.print(f"[bold red]Failed to read target file {from_file}:[/bold red] {exc}")
            raise typer.Exit(code=2) from exc
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            raw_items.append(stripped)

    if not raw_items:
        console.print(
            "[bold red]No download targets specified.[/bold red] "
            "Pass one or more targets (e.g. `tgdl download me:42` or `@chan:10-20`) or `--from-file targets.txt`."
        )
        raise typer.Exit(code=2)

    parsed_targets: list[DownloadTarget] = []
    seen_raw: set[str] = set()
    for raw in raw_items:
        for parsed in _expand_target_or_exit(raw, console):
            if parsed.raw not in seen_raw:
                seen_raw.add(parsed.raw)
                parsed_targets.append(parsed)

    if filename is not None and len(parsed_targets) > 1:
        console.print(
            "[bold red]Invalid options:[/bold red] `--filename` cannot be used when downloading multiple targets."
        )
        raise typer.Exit(code=2)

    return parsed_targets


def _render_download_dry_run(
    targets: Sequence[DownloadTarget],
    console: Console,
    *,
    max_rows: int = 50,
) -> None:
    """Print the expanded download target list without downloading any files."""
    total = len(targets)
    caption = f"Showing first {max_rows} of {total} targets" if total > max_rows else None
    table = Table(
        title=f"Dry-Run — {total} target{'s' if total != 1 else ''} (no files downloaded)",
        caption=caption,
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("#", justify="right", style="dim", no_wrap=True)
    table.add_column("Target", style="bold green", overflow="fold")
    table.add_column("Chat", style="cyan", overflow="fold")
    table.add_column("Msg ID", justify="right", style="white", no_wrap=True)
    table.add_column("Kind", style="magenta", no_wrap=True)

    for idx, t in enumerate(targets[:max_rows], start=1):
        chat_label = str(t.username or t.chat_ref or t.channel_id or "—")
        table.add_row(str(idx), t.raw, chat_label, str(t.message_id), t.kind)

    console.print(table)


def _parse_csv_tokens(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [part.strip() for part in raw.split(",") if part.strip()]


def _pair_chats_and_topics(
    chats: Sequence[str],
    topics: Sequence[str] | None,
) -> list[tuple[str, str | None]]:
    """Pair repeatable ``--chat`` and ``--topic`` arguments cleanly."""
    clean_chats = [c.strip() for c in chats if c and c.strip()]
    clean_topics = [t.strip() for t in (topics or []) if t and t.strip()]
    if not clean_chats:
        if clean_topics:
            raise typer.BadParameter("--topic requires at least one --chat.")
        return []
    if not clean_topics:
        return [(c, None) for c in clean_chats]
    if len(clean_chats) == 1:
        return [(clean_chats[0], t) for t in clean_topics]
    if len(clean_topics) == 1:
        return [(c, clean_topics[0]) for c in clean_chats]
    if len(clean_chats) == len(clean_topics):
        return list(zip(clean_chats, clean_topics, strict=True))
    raise typer.BadParameter(
        f"Cannot pair {len(clean_chats)} --chat value(s) with {len(clean_topics)} --topic value(s). "
        "Provide 1 --chat with multiple --topic values, multiple --chat values with 1 --topic, "
        "or equal counts."
    )


def _build_media_filter(
    *,
    media_types: str | None,
    include: str | None,
    exclude: str | None,
    min_size: str | None,
    max_size: str | None,
    after: str | None,
    before: str | None,
    match: str | None,
) -> MediaFilter:
    """Parse CLI file-filter options into a validated :class:`MediaFilter`."""
    parsed_types = {tok.lower() for tok in _parse_csv_tokens(media_types)} if media_types else None
    include_globs = _parse_csv_tokens(include)
    exclude_globs = _parse_csv_tokens(exclude)

    min_bytes: int | None = None
    max_bytes: int | None = None
    if min_size is not None:
        try:
            min_bytes = parse_size_bytes(min_size)
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid --min-size: {exc}") from exc
    if max_size is not None:
        try:
            max_bytes = parse_size_bytes(max_size)
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid --max-size: {exc}") from exc
    if min_bytes is not None and max_bytes is not None and min_bytes > max_bytes:
        raise typer.BadParameter("--min-size cannot be greater than --max-size.")

    after_ts: float | None = None
    before_ts: float | None = None
    if after is not None:
        try:
            after_ts = parse_date_timestamp(after)
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid --after: {exc}") from exc
    if before is not None:
        try:
            before_ts = parse_date_timestamp(before)
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid --before: {exc}") from exc
    if after_ts is not None and before_ts is not None and after_ts > before_ts:
        raise typer.BadParameter("--after date cannot be later than --before date.")

    return MediaFilter(
        media_types=parsed_types,
        include_globs=include_globs,
        exclude_globs=exclude_globs,
        min_size=min_bytes,
        max_size=max_bytes,
        match_text=match.strip() if match and match.strip() else None,
        after=after_ts,
        before=before_ts,
    )


def _probe_tdjson() -> tuple[str, str]:
    """Query bundled TDLib version via ``tdjson.td_execute``."""
    try:
        import tdjson

        raw = tdjson.td_execute(b'{"@type":"getOption","name":"version"}')
        if isinstance(raw, bytes):
            payload = json.loads(raw.decode("utf-8"))
        elif isinstance(raw, str):
            payload = json.loads(raw)
        else:
            payload = {}
        version = str(payload.get("value", "unknown"))
        return "[bold green]OK[/bold green]", f"TDLib v{version} (bundled native wheel)"
    except Exception as exc:
        return "[bold red]FAIL[/bold red]", f"Unavailable: {exc}"


def _probe_kuricrypt_speed() -> tuple[str, str]:
    """Run a live 8 MiB AES-256-IGE decryption probe via ``kuricrypt``."""
    try:
        import kuricrypt

        size_bytes = 8 * MIB
        payload = b"\x5a" * size_bytes
        key = b"\x11" * 32
        iv = b"\x22" * 32

        # Warm up tiny call so first-call dispatch overhead doesn't skew timing
        kuricrypt.ige256_decrypt(b"\x00" * 64, key, iv)

        start = time.perf_counter()
        out = kuricrypt.ige256_decrypt(payload, key, iv)
        elapsed = max(time.perf_counter() - start, 1e-9)

        if len(out) != size_bytes:
            return (
                "[bold red]FAIL[/bold red]",
                f"Unexpected output length {len(out)} != {size_bytes}",
            )

        mbs = size_bytes / elapsed / MB_DECIMAL
        mibs = size_bytes / elapsed / MIB
        pkg_ver = _pkg_version("kuricrypt")
        return (
            "[bold green]OK[/bold green]",
            f"v{pkg_ver} — {mbs:,.1f} MB/s ({mibs:,.1f} MiB/s) on 8 MiB AES-IGE ({elapsed * 1000:.1f} ms)",
        )
    except Exception as exc:
        return "[bold red]FAIL[/bold red]", f"Unavailable: {exc}"


def _probe_wire_transport(settings: Settings) -> tuple[str, str]:
    """Lazily inspect custom MTProto wire transport (`FastTCPAbridgedO`) and resume support."""
    transport_ok = False
    resume_ok = False
    try:
        mod = importlib.import_module("telegram_premium_download.backends.mtproto_transport")
        transport_ok = hasattr(mod, "FastTCPAbridgedO")
    except Exception:
        transport_ok = False

    try:
        mod_res = importlib.import_module("telegram_premium_download.backends.mtproto_resume")
        resume_ok = hasattr(mod_res, "ResumeStateStore")
    except Exception:
        resume_ok = False

    stream_str = format_bytes(settings.mtproto_stream_limit)
    rcvbuf_str = format_bytes(settings.mtproto_rcvbuf)
    resume_state = "enabled" if settings.mtproto_resume else "disabled"

    if transport_ok and resume_ok:
        return (
            "[bold green]OK[/bold green]",
            f"FastTCPAbridgedO (Obfuscated2={settings.mtproto_obfuscated}, "
            f"stream={stream_str}, rcvbuf={rcvbuf_str}) | Resume checkpoints ({resume_state})",
        )
    parts = [
        f"FastTCPAbridgedO={'ready' if transport_ok else 'unavailable'}",
        f"Resume={'ready' if resume_ok else 'unavailable'} ({resume_state})",
    ]
    return "[bold yellow]WARN[/bold yellow]", " | ".join(parts)


def _probe_zero_copy_finalize() -> tuple[str, str]:
    """Check whether instant zero-copy finalization (macOS APFS clonefile / POSIX hardlink) is available."""
    if sys.platform == "darwin":
        try:
            libc = ctypes.CDLL(None)
            if hasattr(libc, "clonefile"):
                return (
                    "[bold green]OK[/bold green]",
                    "macOS APFS clonefile(2) available (+ os.link hardlink & atomic copy2 fallback)",
                )
        except Exception:
            pass
    if hasattr(os, "link"):
        return (
            "[bold green]OK[/bold green]",
            "POSIX os.link hardlink available (APFS clonefile is macOS-only; atomic copy2 cross-FS)",
        )
    return "[bold yellow]WARN[/bold yellow]", "Atomic copy2 fallback only"


def _pkg_version(dist_name: str) -> str:
    try:
        return importlib.metadata.version(dist_name)
    except importlib.metadata.PackageNotFoundError:
        return "not installed"


def _describe_dir(path: Path) -> str:
    if not path.exists():
        return f"{path} (not created yet)"
    entries = list(path.iterdir())
    return f"{path} ({len(entries)} item{'s' if len(entries) != 1 else ''})"


@app.callback(invoke_without_command=True)
def _root_callback(
    ctx: typer.Context,
    version: bool = typer.Option(
        False,
        "--version",
        "-V",
        help="Show package version and exit.",
        is_eager=True,
    ),
) -> None:
    if version:
        typer.echo(f"telegram-premium-download v{__version__}")
        raise typer.Exit(code=0)
    if ctx.invoked_subcommand is None:
        typer.echo(f"telegram-premium-download v{__version__}")
        typer.echo(
            "Run `tgdl pick` for the interactive file/channel picker, or `tgdl --help` for all commands."
        )


@app.command()
def doctor() -> None:
    """Verify Python, uvloop, TDLib (`tdjson`), Kurigram, `kuricrypt` AES speed, wire/APFS support, and credentials."""
    console = _console()
    settings = Settings()

    table = Table(
        title=f"tgdl doctor — Environment & Engine Diagnostics (v{__version__})",
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("Check", style="bold", no_wrap=True)
    table.add_column("Status", justify="center", no_wrap=True)
    table.add_column("Details", overflow="fold")

    # 1. Python
    py_ver = platform.python_version()
    py_ok = sys.version_info >= (3, 12)
    table.add_row(
        "Python",
        "[bold green]OK[/bold green]" if py_ok else "[bold yellow]WARN[/bold yellow]",
        f"{py_ver} ({platform.system()} {platform.machine()})",
    )

    # 2. uvloop
    try:
        import uvloop

        uvloop_ver = getattr(uvloop, "__version__", _pkg_version("uvloop"))
        table.add_row("uvloop", "[bold green]OK[/bold green]", f"v{uvloop_ver}")
    except ImportError:
        table.add_row(
            "uvloop", "[bold yellow]WARN[/bold yellow]", "Not installed (falling back to asyncio)"
        )

    # 3. tdjson / bundled TDLib
    td_status, td_detail = _probe_tdjson()
    table.add_row("tdjson (TDLib)", td_status, td_detail)

    # 4. kurigram
    try:
        import pyrogram

        kg_ver = getattr(pyrogram, "__version__", _pkg_version("kurigram"))
        table.add_row("kurigram", "[bold green]OK[/bold green]", f"v{kg_ver}")
    except Exception as exc:
        table.add_row("kurigram", "[bold red]FAIL[/bold red]", f"Unavailable: {exc}")

    # 5. kuricrypt live 8 MiB AES-IGE probe
    kc_status, kc_detail = _probe_kuricrypt_speed()
    table.add_row("kuricrypt AES-IGE", kc_status, kc_detail)

    # 6. Wire transport (FastTCPAbridgedO) & resume checkpoints
    wire_status, wire_detail = _probe_wire_transport(settings)
    table.add_row("Wire / Resume", wire_status, wire_detail)

    # 7. Zero-copy finalization (APFS clonefile / hardlink)
    zc_status, zc_detail = _probe_zero_copy_finalize()
    table.add_row("Zero-Copy / APFS", zc_status, zc_detail)

    # 8. .env & TG_API_ID / TG_API_HASH + Config Source
    local_env = Path(".env")
    user_env = USER_CONFIG_ENV
    if local_env.exists() and user_env.exists():
        config_source = f"./.env (overrides {user_env})"
    elif local_env.exists():
        config_source = "./.env"
    elif user_env.exists():
        config_source = str(user_env)
    else:
        config_source = "environment variables (no .env file)"

    has_id = bool(settings.api_id)
    has_hash = bool(settings.api_hash)
    if has_id and has_hash:
        cred_status = "[bold green]OK[/bold green]"
        masked_hash = (
            f"{settings.api_hash[:4]}...{settings.api_hash[-4:]}"
            if settings.api_hash and len(settings.api_hash) >= 8
            else "***"
        )
        cred_detail = (
            f"TG_API_ID={settings.api_id}, TG_API_HASH={masked_hash} | source={config_source}"
        )
    else:
        cred_status = "[bold yellow]MISSING[/bold yellow]"
        missing = [
            name for name, ok in (("TG_API_ID", has_id), ("TG_API_HASH", has_hash)) if not ok
        ]
        cred_detail = (
            f"Missing {', '.join(missing)} (source={config_source}). "
            f"Add credentials to ./.env or {user_env} from https://my.telegram.org/apps"
        )
    table.add_row("Credentials (.env)", cred_status, cred_detail)

    # 9. Data & Session directories
    resolved_data_dir = settings.data_dir.expanduser().resolve()
    data_scope = (
        "global XDG" if resolved_data_dir == USER_DATA_DIR.expanduser().resolve() else "local"
    )
    session_details = (
        f"data_dir={resolved_data_dir} ({data_scope}) | "
        f"tdlib={_describe_dir(settings.tdlib_dir)} | "
        f"mtproto={_describe_dir(settings.mtproto_dir)}"
    )
    dir_status = "[bold green]OK[/bold green]" if settings.data_dir.exists() else "[dim]INIT[/dim]"
    table.add_row("Local Sessions", dir_status, session_details)

    console.print(table)


@app.command()
def auth(
    backend: str = typer.Option(
        "tdlib",
        "--backend",
        "-b",
        help="Backend to authorize: tdlib, mtproto, or both.",
    ),
    qr: bool = typer.Option(
        False,
        "--qr",
        help="Use QR code login (scan from Telegram mobile app -> Settings -> Devices).",
    ),
) -> None:
    """Authenticate a Telegram session (QR or phone + code + 2FA) and verify Premium status."""
    console = _console()
    settings = Settings()
    _require_credentials_or_exit(settings, console)
    selected_backends = _parse_auth_backends(backend, settings)

    def _prompt_phone(msg: str) -> str:
        return Prompt.ask(f"[bold cyan]{msg or 'Phone number (e.g. +1...)'}[/bold cyan]")

    def _prompt_code(msg: str) -> str:
        return Prompt.ask(f"[bold cyan]{msg or 'Telegram login code'}[/bold cyan]")

    def _prompt_password(msg: str) -> str:
        return Prompt.ask(
            f"[bold cyan]{msg or '2FA Cloud Password'}[/bold cyan]",
            password=True,
        )

    def _on_qr_link(url: str) -> None:
        console.print(
            Panel(
                "Open Telegram on your phone → [bold]Settings → Devices → Link Desktop Device[/bold] "
                "and scan this QR code:",
                title="[bold cyan]Telegram QR Login[/bold cyan]",
                border_style="cyan",
            )
        )
        render_qr_terminal(url, console=console)

    async def _run() -> list[AccountStatus]:
        statuses: list[AccountStatus] = []
        for bname in selected_backends:
            console.print(f"\n[bold cyan]Authorizing backend:[/bold cyan] [bold]{bname}[/bold]")
            engine = backends.create_backend(bname, settings)
            try:
                await engine.start()
                status = await engine.authorize(
                    use_qr=qr,
                    prompt_phone=_prompt_phone,
                    prompt_code=_prompt_code,
                    prompt_password=_prompt_password,
                    on_qr_link=_on_qr_link,
                )
                statuses.append(status)
            finally:
                await engine.close()
        return statuses

    try:
        statuses = _run_async(_run())
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Authentication cancelled by user.[/bold yellow]")
        raise typer.Exit(code=130) from None
    except Exception as exc:
        console.print(f"[bold red]Authentication failed:[/bold red] {exc}")
        raise typer.Exit(code=1) from exc

    for status in statuses:
        console.print(render_account_status(status))
        if status.backend == "tdlib" and status.is_premium:
            restarted = status.extra.get("restarted_for_premium")
            if restarted:
                console.print(
                    "[bold green]✓ TDLib performed its automatic post-login Premium restart "
                    "(8 download connections & 16 MiB window active).[/bold green]"
                )
            elif restarted is False:
                console.print(
                    "[green]✓ TDLib loaded persisted Premium state "
                    "(8 download connections & 16 MiB window ready).[/green]"
                )


@app.command()
def whoami(
    backend: str | None = typer.Option(
        None,
        "--backend",
        "-b",
        help="Backend to inspect: tdlib, mtproto, or auto (default: TG_DEFAULT_BACKEND).",
    ),
) -> None:
    """Display the currently authorized Telegram user and Premium status."""
    console = _console()
    settings = Settings()
    _require_credentials_or_exit(settings, console)
    chosen = _parse_backend(backend, settings)

    async def _run() -> AccountStatus:
        engine = backends.create_backend(chosen, settings)
        try:
            await engine.start()
            return await engine.whoami()
        finally:
            await engine.close()

    try:
        status = _run_async(_run())
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Cancelled by user.[/bold yellow]")
        raise typer.Exit(code=130) from None
    except Exception as exc:
        console.print(f"[bold red]Failed to query session ({chosen}):[/bold red] {exc}")
        raise typer.Exit(code=1) from exc

    console.print(render_account_status(status))
    if not status.authorized:
        console.print(
            f"[yellow]Session is not authorized yet. Run:[/yellow] "
            f"[cyan]uv run tgdl auth --backend {chosen} --qr[/cyan]"
        )


@app.command(name="list")
def list_media(
    backend: str | None = typer.Option(
        None,
        "--backend",
        "-b",
        help="Backend to query: tdlib, mtproto, or auto (default: TG_DEFAULT_BACKEND).",
    ),
    limit: int = typer.Option(
        20,
        "--limit",
        "-n",
        min=1,
        max=200,
        help="Maximum number of recent Saved Messages media items to list.",
    ),
) -> None:
    """List recent downloadable media from Saved Messages (`me`)."""
    console = _console()
    settings = Settings()
    _require_credentials_or_exit(settings, console)
    chosen = _parse_backend(backend, settings)

    async def _run() -> list[MediaItem]:
        engine = backends.create_backend(chosen, settings)
        try:
            await engine.start()
            return await engine.list_saved_media(limit=limit)
        finally:
            await engine.close()

    try:
        items = _run_async(_run())
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Cancelled by user.[/bold yellow]")
        raise typer.Exit(code=130) from None
    except Exception as exc:
        console.print(f"[bold red]Failed to list Saved Messages ({chosen}):[/bold red] {exc}")
        raise typer.Exit(code=1) from exc

    if not items:
        console.print(
            "[yellow]No downloadable media found in Saved Messages.[/yellow] "
            "Forward a large video/document to Saved Messages and re-run `tgdl list`."
        )
        return

    console.print(render_media_table(items))


@app.command()
def topics(
    chat: str = typer.Argument(
        ...,
        help="Forum supergroup chat reference (@username, t.me/channel, or numeric chat ID).",
    ),
    backend: str | None = typer.Option(
        None,
        "--backend",
        "-b",
        help="Backend to query: auto, mtproto, or tdlib (default: TG_DEFAULT_BACKEND).",
    ),
) -> None:
    """List all Forum Topics in a public or private Telegram supergroup."""
    console = _console()
    settings = Settings()
    _require_credentials_or_exit(settings, console)
    choice = _parse_backend_choice(backend, settings)
    plan = backends.resolve_backend_plan(choice, settings)

    async def _run() -> list[ForumTopicInfo]:
        for idx, bname in enumerate(plan):
            engine = backends.create_backend(bname, settings)
            try:
                await engine.start()
                list_topics_fn = getattr(engine, "list_forum_topics", None)
                if list_topics_fn is None:
                    if idx + 1 < len(plan):
                        console.print(
                            f"[yellow]Backend '{bname}' does not support listing topics; "
                            f"trying '{plan[idx + 1]}'...[/yellow]"
                        )
                        continue
                    raise RuntimeError(f"Backend {bname!r} does not support listing forum topics.")
                return list(await list_topics_fn(chat))
            except BaseException as exc:
                has_fallback = idx + 1 < len(plan)
                if has_fallback and backends.is_fallback_eligible_error(exc):
                    next_backend = plan[idx + 1]
                    console.print(
                        f"[yellow]Backend '{bname}' failed ({exc}); "
                        f"falling back to '{next_backend}'...[/yellow]"
                    )
                    continue
                raise
            finally:
                try:
                    await engine.close()
                except Exception:
                    pass
        raise RuntimeError("No backend succeeded in listing forum topics.")

    try:
        topic_list = _run_async(_run())
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Cancelled by user.[/bold yellow]")
        raise typer.Exit(code=130) from None
    except Exception as exc:
        console.print(f"[bold red]Failed to list forum topics ({plan[0]}):[/bold red] {exc}")
        raise typer.Exit(code=1) from exc

    if not topic_list:
        console.print(f"[yellow]No forum topics found in {chat!r}.[/yellow]")
        return

    console.print(render_topics_table(chat, topic_list))


def _make_skipped_result(
    *,
    backend_name: str,
    target: DownloadTarget,
    file_path: Path,
) -> DownloadResult:
    size = file_path.stat().st_size if file_path.is_file() else 0
    return DownloadResult(
        backend=backend_name,
        file_path=file_path,
        file_name=file_path.name or target.raw,
        total_bytes=size,
        elapsed_seconds=0.0,
        average_bps=0.0,
        peak_bps=0.0,
        extra={"skipped": True, "target": target.raw},
    )


@app.command()
def download(
    targets: list[str] | None = typer.Argument(
        None,
        help=(
            "One or more Telegram message targets or ranges "
            "(e.g. me:42, @chan:10-25, https://t.me/channel/100-150, t.me/c/12345/67)."
        ),
    ),
    from_file: Path | None = typer.Option(
        None,
        "--from-file",
        "-F",
        help="Read download targets/ranges from a file (one per line; '#' comments and blank lines ignored).",
    ),
    backend: str | None = typer.Option(
        None,
        "--backend",
        "-b",
        help="Download backend: auto, tdlib, or mtproto (default: TG_DEFAULT_BACKEND).",
    ),
    out: Path | None = typer.Option(
        None,
        "--out",
        "-o",
        help="Output directory for downloaded file(s) (default: TG_DOWNLOAD_DIR).",
    ),
    filename: str | None = typer.Option(
        None,
        "--filename",
        "-f",
        help="Override output filename (single-target mode only).",
    ),
    concurrency: int = typer.Option(
        1,
        "--concurrency",
        "-n",
        min=1,
        max=16,
        help="Number of files to download concurrently over one warm session (1–16).",
    ),
    album: bool = typer.Option(
        False,
        "--album",
        help="Expand grouped photo/video album targets into all member messages before downloading.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Print the expanded target list (count + targets) without downloading any files.",
    ),
    connections: int | None = typer.Option(
        None,
        "--connections",
        "-c",
        min=1,
        max=16,
        help="Parallel TCP connections for mtproto backend (1–16).",
    ),
    pipeline: int | None = typer.Option(
        None,
        "--pipeline",
        "-p",
        min=1,
        max=64,
        help="Pipelined in-flight requests per connection for mtproto backend (1–64).",
    ),
    chunk_kb: int | None = typer.Option(
        None,
        "--chunk-kb",
        help="Chunk size in KiB for mtproto backend (power of 2: 4..1024).",
    ),
    no_media_dc: bool = typer.Option(
        False,
        "--no-media-dc",
        help="Disable media_only DC routing (useful for A/B testing the regular-DC ~5 MiB/s cap).",
    ),
    no_cdn: bool = typer.Option(
        False,
        "--no-cdn",
        help="Disable Telegram CDN redirects on mtproto backend.",
    ),
    no_obfuscated: bool = typer.Option(
        False,
        "--no-obfuscated",
        help="Disable Obfuscated2 transport on mtproto backend (use plain FastTCPAbridged).",
    ),
    no_hedging: bool = typer.Option(
        False,
        "--no-hedging",
        help="Disable hedged tail/straggler requests on mtproto backend.",
    ),
    no_adaptive: bool = typer.Option(
        False,
        "--no-adaptive",
        help="Disable AIMD adaptive concurrency window on mtproto backend.",
    ),
    resume: bool = typer.Option(
        True,
        "--resume/--no-resume",
        help="Resume interrupted downloads from .tgdl.part/.tgdl.state.json checkpoints.",
    ),
    skip_existing: bool = typer.Option(
        False,
        "--skip-existing",
        help="Skip targets whose destination file already exists.",
    ),
    continue_on_error: bool = typer.Option(
        False,
        "--continue-on-error",
        help="Continue downloading remaining batch targets if a target fails.",
    ),
    no_cache: bool = typer.Option(
        False,
        "--no-cache",
        help="Bypass any local TDLib/session cache to force a fresh network download.",
    ),
) -> None:
    """Download media from one or more Telegram message targets or ranges with live telemetry."""
    console = _console()
    parsed_targets = _load_targets_or_exit(targets, from_file, filename, console)

    if dry_run and not album:
        _render_download_dry_run(parsed_targets, console)
        return

    effective_resume = resume and (not no_cache)
    settings = _build_settings(
        connections=connections,
        pipeline=pipeline,
        chunk_kb=chunk_kb,
        no_media_dc=no_media_dc,
        no_cdn=no_cdn,
        no_obfuscated=no_obfuscated,
        no_hedging=no_hedging,
        no_adaptive=no_adaptive,
        resume=effective_resume,
    )
    _require_credentials_or_exit(settings, console)

    mtproto_tuned = any(
        (
            connections is not None,
            pipeline is not None,
            chunk_kb is not None,
            no_media_dc,
            no_cdn,
            no_obfuscated,
            no_hedging,
            no_adaptive,
        )
    )
    backend_choice = _parse_backend_choice(backend, settings)
    plan = backends.resolve_backend_plan(backend_choice, settings, mtproto_tuned=mtproto_tuned)

    output_dir = out or settings.download_dir
    if not dry_run:
        output_dir.mkdir(parents=True, exist_ok=True)
    is_batch = len(parsed_targets) > 1

    results: list[DownloadResult] = []
    errors: dict[str, str] = {}
    batch_start = time.monotonic()

    async def _run() -> None:
        nonlocal parsed_targets, is_batch
        active_engines: dict[BackendName, DownloaderBackend] = {}
        engine_lock = asyncio.Lock()

        async def _get_engine(bname: BackendName) -> DownloaderBackend:
            eng = active_engines.get(bname)
            if eng is not None:
                return eng
            async with engine_lock:
                eng = active_engines.get(bname)
                if eng is not None:
                    return eng
                eng = backends.create_backend(bname, settings)
                try:
                    await eng.start()
                except BaseException:
                    try:
                        await eng.close()
                    except Exception:
                        pass
                    raise
                active_engines[bname] = eng
                return eng

        async def _expand_albums(targets_in: list[DownloadTarget]) -> list[DownloadTarget]:
            expanded: list[DownloadTarget] = []
            seen_raw: set[str] = set()
            warned_unsupported = False

            for item in targets_in:
                members: list[DownloadTarget] | None = None
                for idx, bname in enumerate(plan):
                    try:
                        engine = await _get_engine(bname)
                        expand_fn = getattr(engine, "expand_media_group", None)
                        if expand_fn is None:
                            if idx + 1 < len(plan):
                                continue
                            if not warned_unsupported:
                                warned_unsupported = True
                                console.print(
                                    f"[yellow]Backend '{bname}' does not support --album expansion; "
                                    "using targets as-is.[/yellow]"
                                )
                            members = [item]
                            break
                        raw_members = list(await expand_fn(item))
                        members = raw_members or [item]
                        break
                    except BaseException as exc:
                        has_fallback = idx + 1 < len(plan)
                        if has_fallback and backends.is_fallback_eligible_error(exc):
                            continue
                        raise

                for m in members or [item]:
                    if m.raw not in seen_raw:
                        seen_raw.add(m.raw)
                        expanded.append(m)

            return expanded

        async def _download_one(
            parsed_target: DownloadTarget,
            *,
            target_filename: str | None,
            on_progress_override: ProgressCallback | None = None,
            suppress_logs: bool = True,
        ) -> DownloadResult:
            if skip_existing and target_filename:
                candidate = output_dir / target_filename
                if candidate.is_file():
                    return _make_skipped_result(
                        backend_name=plan[0],
                        target=parsed_target,
                        file_path=candidate,
                    )

            for idx, bname in enumerate(plan):
                try:
                    engine = await _get_engine(bname)
                    if on_progress_override is not None:
                        dl_kwargs = _build_download_kwargs(
                            engine,
                            filename=target_filename,
                            on_progress=on_progress_override,
                            overwrite=not skip_existing,
                            no_cache=no_cache,
                            resume=effective_resume,
                        )
                        res = await engine.download(parsed_target, output_dir, **dl_kwargs)
                    else:
                        log_ctx = (
                            _suppress_noisy_backend_logs()
                            if suppress_logs
                            else contextmanager(lambda: (yield))()
                        )
                        with log_ctx:
                            with DownloadProgressDisplay(
                                backend=bname,
                                file_name=target_filename or parsed_target.raw,
                                console=console,
                            ) as progress_ui:
                                dl_kwargs = _build_download_kwargs(
                                    engine,
                                    filename=target_filename,
                                    on_progress=progress_ui,
                                    overwrite=not skip_existing,
                                    no_cache=no_cache,
                                    resume=effective_resume,
                                )
                                res = await engine.download(parsed_target, output_dir, **dl_kwargs)
                    res.extra.setdefault("target", parsed_target.raw)
                    if idx > 0:
                        res.extra["fallback_from"] = plan[0]
                    return res
                except FileExistsError as exc:
                    if skip_existing:
                        existing_path = (
                            Path(exc.filename)
                            if exc.filename
                            else (output_dir / (target_filename or parsed_target.raw))
                        )
                        return _make_skipped_result(
                            backend_name=bname,
                            target=parsed_target,
                            file_path=existing_path,
                        )
                    raise
                except BaseException as exc:
                    has_fallback = idx + 1 < len(plan)
                    if has_fallback and backends.is_fallback_eligible_error(exc):
                        next_backend = plan[idx + 1]
                        console.print(
                            f"[yellow]Primary backend '{bname}' failed ({exc}); "
                            f"falling back to '{next_backend}'...[/yellow]"
                        )
                        continue
                    raise

            raise RuntimeError("No download backend succeeded.")

        try:
            if album:
                parsed_targets = await _expand_albums(parsed_targets)
                is_batch = len(parsed_targets) > 1
                if dry_run:
                    return
                if filename is not None and len(parsed_targets) > 1:
                    raise typer.BadParameter(
                        "`--filename` cannot be used when `--album` expands to multiple targets."
                    )

            if not is_batch:
                res = await _download_one(parsed_targets[0], target_filename=filename)
                results.append(res)
            elif concurrency <= 1:
                total_targets = len(parsed_targets)
                for idx, target_item in enumerate(parsed_targets, start=1):
                    console.print(
                        f"\n[bold cyan][{idx}/{total_targets}][/bold cyan] "
                        f"Downloading [bold]{target_item.raw}[/bold]"
                    )
                    try:
                        res = await _download_one(target_item, target_filename=None)
                        results.append(res)
                    except KeyboardInterrupt:
                        raise
                    except Exception as exc:
                        errors[target_item.raw] = str(exc)
                        console.print(
                            f"[bold red]Target {target_item.raw} failed:[/bold red] {exc}"
                        )
                        if not continue_on_error:
                            break
            else:
                total_targets = len(parsed_targets)
                sem = asyncio.Semaphore(concurrency)
                stop_event = asyncio.Event()
                indexed_results: dict[int, DownloadResult] = {}
                last_bytes: dict[str, int] = {}
                active_names: dict[str, str] = {}
                total_transferred = 0
                completed_cnt = 0
                failed_cnt = 0
                run_start = time.monotonic()

                agg_progress = Progress(
                    SpinnerColumn(),
                    TextColumn("[bold cyan]{task.description}[/bold cyan]"),
                    BarColumn(bar_width=None),
                    TextColumn("[progress.percentage]{task.percentage:>5.1f}%"),
                    TextColumn("{task.fields[counts]}"),
                    TextColumn("{task.fields[speed]}"),
                    TimeRemainingColumn(),
                    console=console,
                    transient=False,
                    refresh_per_second=8,
                )

                with _suppress_noisy_backend_logs():
                    with agg_progress:
                        agg_task = agg_progress.add_task(
                            f"download ({plan[0]} ×{concurrency})",
                            total=total_targets,
                            completed=0,
                            counts=f"0/{total_targets} files",
                            speed="starting...",
                        )

                        def _refresh_agg() -> None:
                            elapsed = max(time.monotonic() - run_start, 1e-6)
                            avg_bps = total_transferred / elapsed
                            counts_str = (
                                f"[bold]{completed_cnt}/{total_targets}[/bold] files "
                                f"[dim](act:{len(active_names)}"
                            )
                            if failed_cnt:
                                counts_str += f" [red]err:{failed_cnt}[/red]"
                            counts_str += ")[/dim]"

                            speed_str = (
                                f"[bold green]{format_speed_mbs(avg_bps)}[/bold green] "
                                f"[dim]({format_bytes(total_transferred)})[/dim]"
                            )
                            if active_names:
                                names = list(active_names.values())
                                shown = names[:2]
                                extra = f" +{len(names) - 2}" if len(names) > 2 else ""
                                speed_str += (
                                    f" [dim]({rich_escape(', '.join(shown) + extra)})[/dim]"
                                )

                            agg_progress.update(
                                agg_task,
                                completed=min(completed_cnt + failed_cnt, total_targets),
                                counts=counts_str,
                                speed=speed_str,
                            )

                        async def _worker(order_idx: int, target_item: DownloadTarget) -> None:
                            nonlocal total_transferred, completed_cnt, failed_cnt
                            if stop_event.is_set():
                                return
                            async with sem:
                                if stop_event.is_set():
                                    return
                                key = target_item.raw
                                last_bytes[key] = 0
                                active_names[key] = target_item.raw
                                _refresh_agg()

                                def _on_item_progress(ev: ProgressEvent, _k: str = key) -> None:
                                    nonlocal total_transferred
                                    prev = last_bytes.get(_k, 0)
                                    delta = max(0, ev.downloaded_bytes - prev)
                                    if delta:
                                        last_bytes[_k] = ev.downloaded_bytes
                                        total_transferred += delta
                                    if ev.file_name:
                                        active_names[_k] = ev.file_name
                                    _refresh_agg()

                                try:
                                    res = await _download_one(
                                        target_item,
                                        target_filename=None,
                                        on_progress_override=_on_item_progress,
                                        suppress_logs=False,
                                    )
                                    if not res.extra.get("skipped"):
                                        prev = last_bytes.get(key, 0)
                                        if res.total_bytes > prev:
                                            total_transferred += res.total_bytes - prev
                                            last_bytes[key] = res.total_bytes
                                    indexed_results[order_idx] = res
                                    completed_cnt += 1
                                except KeyboardInterrupt:
                                    raise
                                except Exception as exc:
                                    errors[target_item.raw] = str(exc)
                                    failed_cnt += 1
                                    if not continue_on_error:
                                        stop_event.set()
                                finally:
                                    active_names.pop(key, None)
                                    last_bytes.pop(key, None)
                                    _refresh_agg()

                        tasks = [
                            asyncio.create_task(_worker(i, item))
                            for i, item in enumerate(parsed_targets)
                        ]
                        await asyncio.gather(*tasks)

                for i in sorted(indexed_results):
                    results.append(indexed_results[i])
        finally:
            for eng in active_engines.values():
                try:
                    await eng.close()
                except Exception:
                    pass

    try:
        _run_async(_run())
    except typer.BadParameter as exc:
        console.print(f"[bold red]Invalid options:[/bold red] {exc}")
        raise typer.Exit(code=2) from exc
    except KeyboardInterrupt:
        if is_batch and (results or errors):
            total_elapsed = max(time.monotonic() - batch_start, 1e-6)
            console.print()
            console.print(render_batch_summary(results, errors, total_elapsed, goal_mbs=GOAL_MBS))
        console.print("\n[bold yellow]Download cancelled by user.[/bold yellow]")
        raise typer.Exit(code=130) from None
    except Exception as exc:
        console.print(f"[bold red]Download failed ({plan[0]}):[/bold red] {exc}")
        raise typer.Exit(code=1) from exc

    if dry_run:
        _render_download_dry_run(parsed_targets, console)
        return

    if not is_batch:
        res = results[0]
        if res.extra.get("skipped"):
            console.print(
                f"[bold cyan]Skipped existing file:[/bold cyan] {res.file_path} "
                f"({format_bytes(res.total_bytes)})"
            )
            return
        console.print(render_download_summary(res, goal_mbs=GOAL_MBS))
        return

    total_elapsed = max(time.monotonic() - batch_start, 1e-6)
    console.print()
    console.print(render_batch_summary(results, errors, total_elapsed, goal_mbs=GOAL_MBS))
    if errors:
        raise typer.Exit(code=1)


@app.command()
def bench(
    target: str = typer.Argument(
        ...,
        help="Telegram message target to benchmark (e.g. me:42, https://t.me/channel/123).",
    ),
    backends_spec: str = typer.Option(
        "tdlib,mtproto",
        "--backends",
        "-b",
        help="Comma-separated backends to benchmark side-by-side (tdlib,mtproto).",
    ),
    out: Path | None = typer.Option(
        None,
        "--out",
        "-o",
        help="Directory for benchmark output (temp directory used by default).",
    ),
    connections: int | None = typer.Option(
        None,
        "--connections",
        "-c",
        min=1,
        max=16,
        help="Parallel TCP connections for mtproto backend (1–16).",
    ),
    pipeline: int | None = typer.Option(
        None,
        "--pipeline",
        "-p",
        min=1,
        max=64,
        help="Pipelined in-flight requests per connection for mtproto backend (1–64).",
    ),
    chunk_kb: int | None = typer.Option(
        None,
        "--chunk-kb",
        help="Chunk size in KiB for mtproto backend (power of 2: 4..1024).",
    ),
    no_obfuscated: bool = typer.Option(
        False,
        "--no-obfuscated",
        help="Disable Obfuscated2 transport on mtproto backend for A/B benchmarking.",
    ),
    no_hedging: bool = typer.Option(
        False,
        "--no-hedging",
        help="Disable hedged tail requests on mtproto backend for A/B benchmarking.",
    ),
    no_adaptive: bool = typer.Option(
        False,
        "--no-adaptive",
        help="Disable AIMD adaptive window on mtproto backend for A/B benchmarking.",
    ),
    keep: bool = typer.Option(
        False,
        "--keep",
        help="Keep downloaded benchmark files instead of cleaning them up afterward.",
    ),
) -> None:
    """Run a side-by-side fresh-network benchmark across backends vs the 16 MB/s goal."""
    console = _console()
    parsed_target = _parse_target_or_exit(target, console)
    selected_backends = _parse_backends_csv(backends_spec)
    settings = _build_settings(
        connections=connections,
        pipeline=pipeline,
        chunk_kb=chunk_kb,
        no_obfuscated=no_obfuscated,
        no_hedging=no_hedging,
        no_adaptive=no_adaptive,
        resume=False,
    )
    _require_credentials_or_exit(settings, console)

    created_temp_dir: Path | None = None
    if out is not None:
        base_out_dir = out
        base_out_dir.mkdir(parents=True, exist_ok=True)
    elif keep:
        base_out_dir = settings.download_dir / "bench"
        base_out_dir.mkdir(parents=True, exist_ok=True)
    else:
        created_temp_dir = Path(tempfile.mkdtemp(prefix="tgdl-bench-"))
        base_out_dir = created_temp_dir

    created_files: list[Path] = []
    comparison = BenchmarkComparison(target=parsed_target.raw)

    async def _run() -> BenchmarkComparison:
        for bname in selected_backends:
            console.print(
                f"\n[bold cyan]Benchmarking backend:[/bold cyan] [bold]{bname}[/bold] "
                f"[dim](fresh network transfer, no_cache=True, resume=False)[/dim]"
            )
            run_dir = base_out_dir / bname
            run_dir.mkdir(parents=True, exist_ok=True)
            engine = backends.create_backend(bname, settings)
            try:
                await engine.start()
                with _suppress_noisy_backend_logs():
                    with DownloadProgressDisplay(
                        backend=bname,
                        file_name=parsed_target.raw,
                        console=console,
                    ) as progress_ui:
                        dl_kwargs = _build_download_kwargs(
                            engine,
                            filename=None,
                            on_progress=progress_ui,
                            overwrite=True,
                            no_cache=True,
                            resume=False,
                        )
                        res = await engine.download(parsed_target, run_dir, **dl_kwargs)
                comparison.results.append(res)
                created_files.append(res.file_path)
            except KeyboardInterrupt:
                raise
            except Exception as exc:
                comparison.errors[bname] = str(exc)
                console.print(f"[bold red]Backend {bname} failed:[/bold red] {exc}")
            finally:
                await engine.close()
        return comparison

    try:
        _run_async(_run())
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Benchmark cancelled by user.[/bold yellow]")
        raise typer.Exit(code=130) from None
    finally:
        if not keep:
            if created_temp_dir is not None and created_temp_dir.exists():
                shutil.rmtree(created_temp_dir, ignore_errors=True)
            else:
                for path in created_files:
                    try:
                        if path.exists():
                            path.unlink()
                    except OSError:
                        pass

    console.print()
    console.print(render_benchmark_table(comparison, goal_mbs=GOAL_MBS))

    if keep and created_files:
        console.print(
            "[dim]Kept benchmark files:[/dim] " + ", ".join(str(p) for p in created_files)
        )

    if not comparison.results and comparison.errors:
        raise typer.Exit(code=1)


@app.command()
def batch(
    targets: list[str] | None = typer.Argument(
        None,
        help="Optional target links, ranges, or IDs to enqueue into the SQLite batch job.",
    ),
    chat: list[str] | None = typer.Option(
        None,
        "--chat",
        help=(
            "Discover media from one or more chats/channels (repeatable: "
            "--chat @chan1 --chat @chan2 --chat 'https://t.me/chan3/42')."
        ),
    ),
    topic: list[str] | None = typer.Option(
        None,
        "--topic",
        "-t",
        help=(
            "Forum topic name or numeric ID (repeatable). Pairs with --chat: "
            "1 chat + N topics scans each topic; N chats + 1 topic applies to each; "
            "N chats + N topics pairs them."
        ),
    ),
    min_id: int | None = typer.Option(
        None,
        "--min-id",
        min=1,
        help="Minimum message ID (inclusive) when scanning --chat.",
    ),
    max_id: int | None = typer.Option(
        None,
        "--max-id",
        min=1,
        help="Maximum message ID (inclusive) when scanning --chat.",
    ),
    limit: int | None = typer.Option(
        None,
        "--limit",
        min=1,
        help="Optional maximum number of media messages to enqueue per --chat scan.",
    ),
    media_types: str | None = typer.Option(
        None,
        "--media-types",
        help="Comma-separated media filter (e.g. 'document,video,photo,audio').",
    ),
    include: str | None = typer.Option(
        None,
        "--include",
        help="Comma-separated filename glob patterns to include (e.g. '*.mp4,*.mkv,*.zip').",
    ),
    exclude: str | None = typer.Option(
        None,
        "--exclude",
        help="Comma-separated filename glob patterns to exclude (e.g. '*sample*,*.jpg').",
    ),
    min_size: str | None = typer.Option(
        None,
        "--min-size",
        help="Minimum file size filter (e.g. '10MB', '500KB', '1.5GiB').",
    ),
    max_size: str | None = typer.Option(
        None,
        "--max-size",
        help="Maximum file size filter (e.g. '2GB', '500MiB').",
    ),
    after: str | None = typer.Option(
        None,
        "--after",
        help="Only include media posted on/after ISO date (e.g. '2026-01-01').",
    ),
    before: str | None = typer.Option(
        None,
        "--before",
        help="Only include media posted on/before ISO date (e.g. '2026-06-01').",
    ),
    match: str | None = typer.Option(
        None,
        "--match",
        help="Case-insensitive substring filter matched against filename or caption.",
    ),
    from_file: Path | None = typer.Option(
        None,
        "--from-file",
        "-f",
        help="Read target links/ranges/IDs from a file (one per line, '#' comments ignored).",
    ),
    job: str = typer.Option(
        "default",
        "--job",
        "-j",
        help="Persistent batch job name in SQLite (re-use to resume cleanly).",
    ),
    state_db: Path | None = typer.Option(
        None,
        "--state-db",
        help="Path to SQLite WAL queue database (defaults to <data_dir>/batch/<job>.db).",
    ),
    concurrency: int = typer.Option(
        4,
        "--concurrency",
        "-n",
        min=1,
        max=16,
        help="Number of files to download concurrently over shared warm pools (4-8 recommended).",
    ),
    backend: str = typer.Option(
        "auto",
        "--backend",
        "-b",
        help="Backend to use: 'auto', 'tdlib', or 'mtproto'.",
    ),
    out: Path | None = typer.Option(
        None,
        "--out",
        "-o",
        help="Output directory for downloaded batch files.",
    ),
    by_chat: bool = typer.Option(
        False,
        "--by-chat",
        help="Organize downloaded files into per-chat / per-topic subfolders.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Scan all chats/topics with filters and preview matched files without downloading or enqueuing.",
    ),
    retry_failed: bool = typer.Option(
        False,
        "--retry-failed",
        help="Re-enqueue previously failed items in this SQLite job.",
    ),
    skip_existing: bool = typer.Option(
        True,
        "--skip-existing/--no-skip-existing",
        help="Skip files already present on disk with matching size.",
    ),
    dedupe_names: bool = typer.Option(
        False,
        "--dedupe-names",
        help="Always prefix filenames with '<msg_id>_' to avoid collisions across thousands of files.",
    ),
    resume: bool | None = typer.Option(
        None,
        "--resume/--no-resume",
        help="Enable/disable per-file chunk resume checkpoints for MTProto.",
    ),
    max_retries: int = typer.Option(
        2,
        "--max-retries",
        min=0,
        max=10,
        help="Per-item retry limit on transient network/reference errors.",
    ),
    connections: int | None = typer.Option(None, "--connections", "-c", min=1, max=16),
    pipeline: int | None = typer.Option(None, "--pipeline", "-p", min=1, max=64),
    chunk_kb: int | None = typer.Option(None, "--chunk-kb", min=4, max=1024),
    no_media_dc: bool = typer.Option(False, "--no-media-dc"),
    no_cdn: bool = typer.Option(False, "--no-cdn"),
    no_obfuscated: bool = typer.Option(False, "--no-obfuscated"),
    no_hedging: bool = typer.Option(False, "--no-hedging"),
    no_adaptive: bool = typer.Option(False, "--no-adaptive"),
) -> None:
    """Crash-safe SQLite concurrent batch downloader built for 3,000–4,000+ files."""
    import signal

    from .batch import BatchDownloader, BatchQueueStore

    console = _console()
    settings = _build_settings(
        connections=connections,
        pipeline=pipeline,
        chunk_kb=chunk_kb,
        no_media_dc=no_media_dc,
        no_cdn=no_cdn,
        no_obfuscated=no_obfuscated,
        no_hedging=no_hedging,
        no_adaptive=no_adaptive,
        resume=resume,
    )
    choice = _parse_backend_choice(backend, settings)
    chat_topic_pairs = _pair_chats_and_topics(chat or [], topic)
    media_filter = _build_media_filter(
        media_types=media_types,
        include=include,
        exclude=exclude,
        min_size=min_size,
        max_size=max_size,
        after=after,
        before=before,
        match=match,
    )

    raw_targets: list[str] = []
    parsed_cli_targets: list[DownloadTarget] = []
    if targets or from_file is not None:
        parsed_cli_targets = _load_targets_or_exit(targets, from_file, None, console)
        raw_targets = [t.raw for t in parsed_cli_targets]

    # Pure offline target dry-run (no --chat scanning required).
    if dry_run and not chat_topic_pairs:
        if not parsed_cli_targets:
            console.print(
                "[yellow]No items to preview. Provide targets, --from-file, or --chat.[/yellow]"
            )
            return
        preview_items = [
            MediaItem(
                chat_id=t.chat_ref if isinstance(t.chat_ref, int) else 0,
                message_id=t.message_id,
                file_name=t.raw,
                file_size=0,
                media_type="target",
                link_hint=t.raw,
                source_label=str(t.username or t.chat_ref or "targets"),
            )
            for t in parsed_cli_targets
        ]
        console.print(render_dry_run_preview(preview_items))
        return

    _require_credentials_or_exit(settings, console)

    mtproto_tuned = any(
        [
            connections is not None,
            pipeline is not None,
            chunk_kb is not None,
            no_media_dc,
            no_cdn,
            no_obfuscated,
            no_hedging,
            no_adaptive,
        ]
    )
    plan = backends.resolve_backend_plan(choice, settings, mtproto_tuned=mtproto_tuned)
    selected_backend = plan[0]

    parsed_media_types = media_filter.media_types

    async def _scan_pair(
        engine: DownloaderBackend,
        chat_ref: str,
        topic_ref: str | None,
        *,
        on_page_cb: Any = None,
    ) -> list[MediaItem]:
        list_fn = getattr(engine, "list_chat_media", None)
        if list_fn is None:
            raise RuntimeError(f"Backend {engine.name!r} does not support chat discovery.")

        topic_note = f" (topic {topic_ref!r})" if topic_ref else ""
        console.print(f"[cyan]Scanning media in {chat_ref!r}{topic_note}...[/cyan]")

        list_kwargs: dict[str, Any] = {
            "min_id": min_id,
            "max_id": max_id,
            "limit": limit,
            "media_types": parsed_media_types,
        }
        if topic_ref is not None:
            if _supports_kwarg(list_fn, "topic"):
                list_kwargs["topic"] = topic_ref
            else:
                raise RuntimeError(
                    f"Backend {engine.name!r} does not support --topic filtering. "
                    "Use '--backend mtproto' (or '--backend auto')."
                )

        supports_filter = _supports_kwarg(list_fn, "media_filter")
        if supports_filter and media_filter.is_active:
            list_kwargs["media_filter"] = media_filter

        if on_page_cb is not None and _supports_kwarg(list_fn, "on_page"):
            if supports_filter or not media_filter.is_active:
                list_kwargs["on_page"] = on_page_cb
            else:
                list_kwargs["on_page"] = lambda page: on_page_cb(
                    [it for it in page if media_filter.matches(it)]
                )

        discovered = list(await list_fn(chat_ref, **list_kwargs))
        if not supports_filter and media_filter.is_active:
            discovered = [it for it in discovered if media_filter.matches(it)]
        return discovered

    if dry_run:

        async def _run_dry() -> list[MediaItem]:
            engine = backends.create_backend(selected_backend, settings)
            await engine.start()
            try:
                all_items: list[MediaItem] = []
                for c_ref, t_ref in chat_topic_pairs:
                    items = await _scan_pair(engine, c_ref, t_ref)
                    all_items.extend(items)
                return all_items
            finally:
                await engine.close()

        try:
            preview = _run_async(_run_dry())
        except KeyboardInterrupt:
            console.print("\n[bold yellow]Dry-run scan cancelled by user.[/bold yellow]")
            raise typer.Exit(code=130) from None
        except Exception as exc:
            console.print(f"[bold red]Dry-run scan error:[/bold red] {exc}")
            raise typer.Exit(code=1) from exc

        console.print()
        console.print(render_dry_run_preview(preview))
        return

    out_dir = out if out is not None else settings.download_dir / job
    out_dir.mkdir(parents=True, exist_ok=True)
    db_path = state_db if state_db is not None else settings.data_dir / "batch" / f"{job}.db"

    async def _run():
        with BatchQueueStore(db_path) as store:
            source_desc = (
                ", ".join(f"{c}/{t}" if t else c for c, t in chat_topic_pairs)
                if chat_topic_pairs
                else (str(from_file) if from_file else "cli-targets")
            )
            store.ensure_run(
                job,
                source=source_desc,
                backend=selected_backend,
                output_dir=out_dir,
            )

            if raw_targets:
                added = store.enqueue_targets(job, raw_targets)
                console.print(f"[dim]Enqueued {added} new target(s) into job '{job}'.[/dim]")

            engine = backends.create_backend(selected_backend, settings)
            fallback_engine: DownloaderBackend | None = None
            await engine.start()
            try:
                for c_ref, t_ref in chat_topic_pairs:
                    page_added = 0

                    def _on_page(page: Sequence[MediaItem]) -> None:
                        nonlocal page_added
                        if page:
                            page_added += store.enqueue_media_items(job, page)

                    discovered = await _scan_pair(
                        engine,
                        c_ref,
                        t_ref,
                        on_page_cb=_on_page,
                    )
                    added = page_added + store.enqueue_media_items(job, discovered)
                    console.print(
                        f"[green]Discovered {len(discovered)} media item(s) "
                        f"({added} newly queued in {db_path}).[/green]"
                    )

                if retry_failed:
                    requeued = store.requeue_failed(job)
                    if requeued:
                        console.print(f"[yellow]Re-queued {requeued} failed item(s).[/yellow]")

                st_before = store.stats(job)
                if st_before.total == 0:
                    console.print(
                        "[yellow]No items queued. Provide targets, --from-file, or --chat.[/yellow]"
                    )
                    return None

                loop = asyncio.get_running_loop()
                with _suppress_noisy_backend_logs():
                    with BatchProgressDisplay(
                        run_id=job,
                        backend=selected_backend,
                        concurrency=concurrency,
                        console=console,
                    ) as display:
                        runner_kwargs: dict[str, Any] = {
                            "run_id": job,
                            "output_dir": out_dir,
                            "concurrency": concurrency,
                            "skip_existing": skip_existing,
                            "dedupe_names": dedupe_names,
                            "resume_files": settings.mtproto_resume if resume is None else resume,
                            "max_retries": max_retries,
                            "on_progress": display,
                        }
                        if _supports_kwarg(BatchDownloader.__init__, "organize_by_chat"):
                            runner_kwargs["organize_by_chat"] = by_chat
                        if len(plan) > 1 and _supports_kwarg(
                            BatchDownloader.__init__, "fallback_backend"
                        ):
                            fallback_engine = backends.create_backend(plan[1], settings)
                            runner_kwargs["fallback_backend"] = fallback_engine

                        runner = BatchDownloader(
                            engine,
                            store,
                            **runner_kwargs,
                        )

                        installed_signals: list[int] = []
                        for sig in (signal.SIGINT, signal.SIGTERM):
                            try:
                                loop.add_signal_handler(sig, runner.request_stop)
                                installed_signals.append(sig)
                            except (NotImplementedError, RuntimeError):
                                pass

                        try:
                            return await runner.run()
                        finally:
                            for sig in installed_signals:
                                try:
                                    loop.remove_signal_handler(sig)
                                except Exception:
                                    pass
            finally:
                await engine.close()
                if fallback_engine is not None:
                    try:
                        await fallback_engine.close()
                    except Exception:
                        pass

    try:
        report = _run_async(_run())
    except KeyboardInterrupt:
        console.print(
            "\n[bold yellow]Batch paused cleanly — resume with the same --job.[/bold yellow]"
        )
        raise typer.Exit(code=130) from None
    except Exception as exc:
        console.print(f"[bold red]Batch error:[/bold red] {exc}")
        raise typer.Exit(code=1) from exc

    if report is None:
        return

    console.print()
    console.print(render_batch_run_report(report, goal_mbs=GOAL_MBS))
    if report.interrupted:
        raise typer.Exit(code=130)
    if report.stats.failed > 0 and report.stats.completed == 0 and report.stats.skipped == 0:
        raise typer.Exit(code=1)


@app.command()
def pick(
    backend: str = typer.Option(
        "auto",
        "--backend",
        "-b",
        help="Backend to use: 'auto', 'mtproto', or 'tdlib'.",
    ),
    out: Path | None = typer.Option(
        None,
        "--out",
        "-o",
        help="Default output directory for downloaded files.",
    ),
    concurrency: int = typer.Option(
        4,
        "--concurrency",
        "-n",
        min=1,
        max=16,
        help="Default concurrent downloads when picking multiple files.",
    ),
) -> None:
    """Interactive Rich picker to browse chats, Forum Topics, and choose exact files to download."""
    from .interactive import run_interactive_picker
    from .sdk import TelegramDownloader

    console = _console()
    settings = _build_settings()
    choice = _parse_backend_choice(backend, settings)
    _require_credentials_or_exit(settings, console)
    out_dir = out if out is not None else settings.download_dir

    async def _run() -> None:
        async with TelegramDownloader(backend=choice, settings=settings) as dl:
            with _suppress_noisy_backend_logs():
                await run_interactive_picker(
                    dl,
                    default_out=out_dir,
                    default_concurrency=concurrency,
                    console=console,
                    goal_mbs=GOAL_MBS,
                )

    try:
        _run_async(_run())
    except KeyboardInterrupt:
        console.print("\n[bold yellow]Cancelled.[/bold yellow]")
        raise typer.Exit(code=130) from None
    except Exception as exc:
        console.print(f"[bold red]Interactive picker error:[/bold red] {exc}")
        raise typer.Exit(code=1) from exc


@app.command(name="browse", hidden=True)
def browse_alias(
    backend: str = typer.Option("auto", "--backend", "-b"),
    out: Path | None = typer.Option(None, "--out", "-o"),
    concurrency: int = typer.Option(4, "--concurrency", "-n", min=1, max=16),
) -> None:
    """Alias for `tgdl pick`."""
    pick(backend=backend, out=out, concurrency=concurrency)


def main(argv: list[str] | None = None) -> None:
    """Entry point for `tgdl` / `telegram-premium-download` scripts."""
    if argv is not None:
        app(args=argv, standalone_mode=False)
        return

    prog = Path(sys.argv[0]).name if sys.argv else ""
    if prog in {"pytest", "py.test"} or prog.startswith("pytest"):
        app(args=[], standalone_mode=False)
        return

    app()


if __name__ == "__main__":
    main()
