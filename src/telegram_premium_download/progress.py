"""Rich terminal progress bars, QR rendering, and benchmark/batch/media tables."""

from __future__ import annotations

import datetime
import io
from collections.abc import Mapping, Sequence
from types import TracebackType
from typing import Any

import segno
from rich.console import Console, RenderableType
from rich.markup import escape as rich_escape
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    Progress,
    ProgressColumn,
    SpinnerColumn,
    Task,
    TaskID,
    TextColumn,
    TimeRemainingColumn,
)
from rich.table import Table
from rich.text import Text

from .models import (
    AccountStatus,
    BenchmarkComparison,
    DownloadResult,
    ForumTopicInfo,
    MediaItem,
    ProgressEvent,
)

MIB = 1024 * 1024
MB_DECIMAL = 1_000_000


def format_bytes(num_bytes: float) -> str:
    """Format a byte count using binary IEC units (B, KiB, MiB, GiB)."""
    value = float(max(0.0, num_bytes))
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    idx = 0
    while value >= 1024.0 and idx < len(units) - 1:
        value /= 1024.0
        idx += 1
    if idx == 0:
        return f"{int(value)} B"
    if value >= 100:
        return f"{value:.1f} {units[idx]}"
    return f"{value:.2f} {units[idx]}"


def format_speed_mibs(bps: float) -> str:
    """Format bytes/sec as binary MiB/s."""
    return f"{max(0.0, bps) / MIB:.2f} MiB/s"


def format_speed_mbs(bps: float) -> str:
    """Format bytes/sec as decimal MB/s."""
    return f"{max(0.0, bps) / MB_DECIMAL:.2f} MB/s"


def format_duration(seconds: float) -> str:
    """Format an elapsed duration cleanly."""
    secs = max(0.0, seconds)
    if secs < 10.0:
        return f"{secs:.2f}s"
    if secs < 60.0:
        return f"{secs:.1f}s"
    minutes, rem = divmod(int(secs), 60)
    if minutes < 60:
        return f"{minutes}m {rem:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m {rem:02d}s"


def _format_finalize_duration(seconds: float) -> str:
    """Format sub-second finalization durations with millisecond precision."""
    secs = max(0.0, seconds)
    if secs < 1.0:
        return f"{secs:.3f}s"
    return format_duration(secs)


def format_dc_badge(
    dc_id: int | None,
    is_media_dc: bool | None,
    *,
    is_cdn: bool = False,
    backend: str = "",
    connections: int = 1,
) -> str:
    """Build a concise DC / route badge such as 'DC2 media_only', 'CDN', or 'TDLib 8-conn'."""
    if is_cdn:
        return f"DC{dc_id} CDN" if dc_id is not None else "CDN"
    if backend == "tdlib":
        conn_label = f"TDLib {connections}-conn"
        if dc_id is not None:
            route = "media_only" if is_media_dc else "DC"
            return (
                f"{conn_label} (DC{dc_id} {route})" if is_media_dc else f"{conn_label} (DC{dc_id})"
            )
        return conn_label
    if dc_id is not None:
        if is_media_dc is True:
            return f"DC{dc_id} media_only"
        if is_media_dc is False:
            return f"DC{dc_id} regular"
        return f"DC{dc_id}"
    if is_media_dc is True:
        return "media_only"
    if is_media_dc is False:
        return "regular DC"
    return "auto"


class _MiBProgressColumn(ProgressColumn):
    """Render downloaded / total size in MiB, plus optional resumed byte badge."""

    def render(self, task: Task) -> Text:
        completed_mib = task.completed / MIB
        resumed_bytes = int(task.fields.get("resumed_bytes", 0))
        text = Text()
        if task.total and task.total > 0:
            total_mib = task.total / MIB
            text.append(f"{completed_mib:.1f}/{total_mib:.1f} MiB", style="cyan")
        else:
            text.append(f"{completed_mib:.1f} MiB", style="cyan")
        if resumed_bytes > 0:
            text.append(f" (+{format_bytes(resumed_bytes)} resumed)", style="dim green")
        return text


class _SpeedMetricsColumn(ProgressColumn):
    """Render live MiB/s & MB/s, peak MiB/s, socket/window badge, DC badge, and wire health."""

    def render(self, task: Task) -> Text:
        instant_bps = float(task.fields.get("instant_bps", 0.0))
        peak_bps = float(task.fields.get("peak_bps", 0.0))
        connections = int(task.fields.get("connections", 1))
        in_flight = int(task.fields.get("in_flight", 1))
        healthy_connections = task.fields.get("healthy_connections")
        window_limit = task.fields.get("window_limit")
        dc_badge = str(task.fields.get("dc_badge", ""))
        retries = int(task.fields.get("retries", 0))
        resets = int(task.fields.get("resets", 0))
        hedged_requests = int(task.fields.get("hedged_requests", 0))
        status_note = str(task.fields.get("status_note", "")).strip()

        live_mibs = instant_bps / MIB
        live_mbs = instant_bps / MB_DECIMAL
        peak_mibs = peak_bps / MIB

        text = Text()
        speed_style = "bold green" if live_mbs >= 16.0 else "bold yellow"
        text.append(f"{live_mibs:.1f} MiB/s", style=speed_style)
        text.append(f" ({live_mbs:.1f} MB/s)", style="dim")
        text.append(f" | peak {peak_mibs:.1f} MiB/s", style="magenta")

        # Socket health / AIMD concurrency badge
        if healthy_connections is not None and window_limit is not None:
            h_conn = max(0, int(healthy_connections))
            w_lim = max(1, int(window_limit))
            conn_badge = f"{h_conn}/{connections}×{w_lim}"
            conn_style = "bold yellow" if h_conn < connections else "blue"
        elif healthy_connections is not None:
            h_conn = max(0, int(healthy_connections))
            conn_badge = f"{h_conn}/{connections}×{in_flight}"
            conn_style = "bold yellow" if h_conn < connections else "blue"
        elif window_limit is not None:
            w_lim = max(1, int(window_limit))
            conn_badge = f"{connections}×{w_lim}"
            conn_style = "blue"
        else:
            conn_badge = f"{connections}×{in_flight}"
            conn_style = "blue"
        text.append(f" | {conn_badge}", style=conn_style)

        if dc_badge:
            text.append(f" | {dc_badge}", style="bold cyan")

        health_tokens: list[str] = []
        if retries > 0:
            health_tokens.append(f"r:{retries}")
        if resets > 0:
            health_tokens.append(f"rst:{resets}")
        if hedged_requests > 0:
            health_tokens.append(f"h:{hedged_requests}")
        if health_tokens:
            text.append(f" | {' '.join(health_tokens)}", style="yellow")

        if status_note:
            text.append(f" | {status_note}", style="dim yellow")

        return text


class DownloadProgressDisplay:
    """Live Rich progress wrapper driven by :class:`ProgressEvent` updates."""

    def __init__(
        self,
        *,
        backend: str = "",
        file_name: str = "downloading...",
        total_bytes: int | None = None,
        console: Console | None = None,
        transient: bool = False,
    ) -> None:
        self.backend = backend
        self.file_name = file_name
        self.total_bytes = total_bytes if total_bytes and total_bytes > 0 else None
        self.console = console or Console()
        self.progress = Progress(
            SpinnerColumn(),
            TextColumn("[bold white]{task.fields[filename]}[/bold white]"),
            BarColumn(bar_width=24),
            TextColumn("[progress.percentage]{task.percentage:>5.1f}%"),
            _MiBProgressColumn(),
            _SpeedMetricsColumn(),
            TextColumn("ETA"),
            TimeRemainingColumn(compact=True),
            console=self.console,
            transient=transient,
            refresh_per_second=10,
        )
        self._task_id: TaskID | None = None
        self._last_event: ProgressEvent | None = None

    def __enter__(self) -> DownloadProgressDisplay:
        self.progress.__enter__()
        self._task_id = self.progress.add_task(
            description=self.file_name,
            total=self.total_bytes,
            filename=_truncate_filename(self.file_name),
            instant_bps=0.0,
            peak_bps=0.0,
            connections=1,
            in_flight=1,
            healthy_connections=None,
            window_limit=None,
            dc_badge=format_dc_badge(None, None, backend=self.backend),
            retries=0,
            resets=0,
            hedged_requests=0,
            resumed_bytes=0,
            status_note="",
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.progress.__exit__(exc_type, exc_val, exc_tb)

    def update(self, event: ProgressEvent) -> None:
        """Apply a new :class:`ProgressEvent` to the active progress task."""
        self._last_event = event
        if self._task_id is None:
            return

        display_name = event.file_name or self.file_name
        total = event.total_bytes if event.total_bytes > 0 else self.total_bytes
        speed_bps = event.instant_bps if event.instant_bps > 0 else event.average_bps
        dc_badge = format_dc_badge(
            event.dc_id,
            event.is_media_dc,
            is_cdn=event.is_cdn,
            backend=self.backend,
            connections=event.active_connections,
        )

        update_kwargs: dict[str, Any] = {
            "completed": event.downloaded_bytes,
            "filename": _truncate_filename(display_name),
            "instant_bps": speed_bps,
            "peak_bps": max(event.peak_bps, speed_bps),
            "connections": max(1, event.active_connections),
            "in_flight": max(1, event.in_flight_requests),
            "healthy_connections": event.healthy_connections,
            "window_limit": event.window_limit,
            "dc_badge": dc_badge,
            "retries": max(0, event.retries),
            "resets": max(0, event.resets),
            "hedged_requests": max(0, event.hedged_requests),
            "resumed_bytes": max(0, event.resumed_bytes),
            "status_note": event.status_note,
        }
        if total is not None and total > 0:
            update_kwargs["total"] = total

        self.progress.update(self._task_id, **update_kwargs)

    def __call__(self, event: ProgressEvent) -> None:
        """Allow passing this display instance directly as a ProgressCallback."""
        self.update(event)


def _truncate_filename(name: str, max_len: int = 32) -> str:
    if len(name) <= max_len:
        return name
    head = max_len // 2 - 2
    tail = max_len - head - 3
    return f"{name[:head]}...{name[-tail:]}"


def render_qr_terminal(url: str, console: Console | None = None) -> str:
    """Generate a compact scannable terminal QR code via ``segno``.

    Prints the QR code to *console* when provided and always returns the
    rendered Unicode string.
    """
    buf = io.StringIO()
    segno.make(url).terminal(out=buf, compact=True)
    qr_text = buf.getvalue()
    if console is not None:
        console.print(qr_text, highlight=False, soft_wrap=True, end="")
    return qr_text


def render_account_status(status: AccountStatus) -> Panel:
    """Build a Rich Panel summarizing an authenticated (or unauthorized) session."""
    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold dim", no_wrap=True)
    grid.add_column()

    auth_badge = (
        "[bold green]Authorized[/bold green]"
        if status.authorized
        else "[bold red]Not Authorized[/bold red]"
    )
    premium_badge = (
        "[bold magenta]Telegram Premium ✓[/bold magenta]"
        if status.is_premium
        else "[yellow]Standard (Non-Premium)[/yellow]"
    )

    grid.add_row("Backend", f"[bold cyan]{status.backend}[/bold cyan]")
    grid.add_row("Session", auth_badge)
    if status.authorized:
        identity_parts = []
        if status.full_name:
            identity_parts.append(status.full_name)
        if status.username:
            identity_parts.append(f"@{status.username.lstrip('@')}")
        if status.user_id is not None:
            identity_parts.append(f"(id: {status.user_id})")
        grid.add_row("Account", " ".join(identity_parts) or "Unknown")
        grid.add_row("Plan", premium_badge)
    if status.dc_id is not None:
        grid.add_row("Home DC", f"DC{status.dc_id}")
    if status.engine_version:
        grid.add_row("Engine", status.engine_version)

    restarted = status.extra.get("restarted_for_premium")
    if restarted is True:
        grid.add_row(
            "Premium Init",
            "[bold green]Auto-restarted TDLib post-login (8-conn / 16 MiB window active)[/bold green]",
        )
    elif restarted is False and status.backend == "tdlib" and status.is_premium:
        grid.add_row(
            "Premium Init",
            "[green]Persisted Premium session (8-conn / 16 MiB window already active)[/green]",
        )

    for key, val in status.extra.items():
        if key == "restarted_for_premium":
            continue
        grid.add_row(key.replace("_", " ").title(), str(val))

    border = "green" if status.authorized else "yellow"
    return Panel(grid, title=f"[bold]Account Status ({status.backend})[/bold]", border_style=border)


def _format_telemetry_notes(result: DownloadResult) -> str:
    """Format non-zero resilience / resume / finalization metrics into a compact string."""
    parts: list[str] = []
    if result.resets > 0:
        parts.append(f"rst:{result.resets}")
    if result.hedged_requests > 0 or result.hedged_wins > 0:
        if result.hedged_requests > 0:
            parts.append(f"hedge:{result.hedged_wins}/{result.hedged_requests}")
        else:
            parts.append(f"hedge:{result.hedged_wins}")
    if result.resumed_bytes > 0:
        parts.append(f"+{format_bytes(result.resumed_bytes)} resumed")
    finalize_method = result.extra.get("finalize_method")
    if result.finalize_seconds > 0 or finalize_method:
        fin_str = _format_finalize_duration(result.finalize_seconds)
        if finalize_method:
            parts.append(f"fin:{fin_str} ({finalize_method})")
        else:
            parts.append(f"fin:{fin_str}")
    return " | ".join(parts)


def render_download_summary(result: DownloadResult, goal_mbs: float = 16.0) -> Panel:
    """Build a Rich Panel highlighting download throughput and goal pass/below status."""
    passed = result.average_mbs_decimal >= goal_mbs
    goal_badge = (
        f"[bold green]PASS[/bold green] (>= {goal_mbs:.1f} MB/s target)"
        if passed
        else f"[bold yellow]BELOW[/bold yellow] (< {goal_mbs:.1f} MB/s target)"
    )
    premium_label = (
        "[bold magenta]Premium ✓[/bold magenta]"
        if result.is_premium
        else "[yellow]Standard[/yellow]"
    )
    dc_badge = format_dc_badge(
        result.dc_id,
        result.is_media_dc,
        is_cdn=result.is_cdn,
        backend=result.backend,
        connections=result.connections,
    )

    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold dim", no_wrap=True)
    grid.add_column()

    grid.add_row("Result", goal_badge)
    grid.add_row("Backend", f"[bold cyan]{result.backend}[/bold cyan]")
    grid.add_row("File", f"{result.file_name} ({format_bytes(result.total_bytes)})")
    grid.add_row("Saved To", str(result.file_path))
    grid.add_row(
        "Average Speed",
        f"[bold white]{format_speed_mbs(result.average_bps)}[/bold white] "
        f"([cyan]{format_speed_mibs(result.average_bps)}[/cyan])",
    )
    grid.add_row(
        "Peak Speed",
        f"[magenta]{format_speed_mibs(result.peak_bps)}[/magenta] "
        f"({format_speed_mbs(result.peak_bps)})",
    )
    grid.add_row("Elapsed", format_duration(result.elapsed_seconds))
    grid.add_row("Account", premium_label)
    grid.add_row("Route / DC", dc_badge)

    conn_detail = f"{result.connections} conn × {result.pipeline_depth} pipe"
    if result.chunk_size:
        conn_detail += f" ({format_bytes(result.chunk_size)} chunks)"
    grid.add_row("Concurrency", conn_detail)
    grid.add_row(
        "Flood Waits / Retries", f"{result.flood_waits} flood waits, {result.retries} retries"
    )

    if result.resets > 0 or result.hedged_requests > 0 or result.hedged_wins > 0:
        health_parts: list[str] = []
        if result.resets > 0:
            health_parts.append(f"{result.resets} socket reset{'s' if result.resets != 1 else ''}")
        if result.hedged_requests > 0 or result.hedged_wins > 0:
            if result.hedged_requests > 0:
                health_parts.append(f"{result.hedged_wins}/{result.hedged_requests} hedged wins")
            else:
                health_parts.append(f"{result.hedged_wins} hedged wins")
        grid.add_row("Resets / Hedges", ", ".join(health_parts))

    if result.resumed_bytes > 0:
        grid.add_row(
            "Resumed",
            f"[green]+{format_bytes(result.resumed_bytes)}[/green] skipped from checkpoint",
        )

    finalize_method = result.extra.get("finalize_method")
    if result.finalize_seconds > 0 or finalize_method:
        fin_detail = _format_finalize_duration(result.finalize_seconds)
        if finalize_method:
            fin_detail = f"{fin_detail} ({finalize_method})"
        grid.add_row("Finalization", fin_detail)

    fallback_from = result.extra.get("fallback_from")
    if fallback_from:
        grid.add_row(
            "Fallback",
            f"[yellow]Auto-switched from {fallback_from} → {result.backend}[/yellow]",
        )

    if result.restarted_for_premium:
        grid.add_row("TDLib Premium Restart", "[green]Performed automatically[/green]")

    border_style = "green" if passed else "yellow"
    return Panel(
        grid,
        title=f"[bold]Download Summary — {result.backend}[/bold]",
        border_style=border_style,
    )


def render_benchmark_table(comparison: BenchmarkComparison, goal_mbs: float = 16.0) -> Table:
    """Build a side-by-side Rich Table comparing benchmarked backends vs the target goal."""
    caption_parts = [f"Goal: >= {goal_mbs:.1f} MB/s"]
    if comparison.results:
        first = comparison.results[0]
        caption_parts.append(f"File: {first.file_name} ({format_bytes(first.total_bytes)})")

    show_telemetry = any(
        res.resets > 0
        or res.hedged_requests > 0
        or res.hedged_wins > 0
        or res.resumed_bytes > 0
        or res.finalize_seconds > 0
        or bool(res.extra.get("finalize_method"))
        for res in comparison.results
    )

    table = Table(
        title=f"Benchmark Comparison — {comparison.target}",
        caption=" | ".join(caption_parts),
        show_lines=True,
        header_style="bold cyan",
    )
    table.add_column("Backend", style="bold", no_wrap=True)
    table.add_column("Avg MB/s", justify="right", no_wrap=True)
    table.add_column("MiB/s", justify="right", no_wrap=True)
    table.add_column("Peak", justify="right", no_wrap=True)
    table.add_column("Time", justify="right", no_wrap=True)
    table.add_column("Conn", justify="center", no_wrap=True)
    table.add_column("Route / DC", overflow="fold")
    if show_telemetry:
        table.add_column("Health / Finalize", overflow="fold")
    table.add_column("Goal", justify="center", no_wrap=True)

    best_avg = max((r.average_bps for r in comparison.results), default=0.0)

    for res in comparison.results:
        passed = res.average_mbs_decimal >= goal_mbs
        is_best = len(comparison.results) > 1 and res.average_bps == best_avg and best_avg > 0
        backend_label = f"{res.backend} ★" if is_best else res.backend
        avg_mbs_str = f"{res.average_mbs_decimal:.2f}"
        if is_best:
            avg_mbs_str = f"[bold green]{avg_mbs_str}[/bold green]"
        status_cell = (
            "[bold green]PASS[/bold green]" if passed else "[bold yellow]BELOW[/bold yellow]"
        )
        dc_badge = format_dc_badge(
            res.dc_id,
            res.is_media_dc,
            is_cdn=res.is_cdn,
            backend=res.backend,
            connections=res.connections,
        )
        if res.flood_waits:
            dc_badge = f"{dc_badge} ({res.flood_waits} flood{'s' if res.flood_waits != 1 else ''})"

        row: list[str] = [
            backend_label,
            avg_mbs_str,
            f"{res.average_mbps:.2f}",
            f"{res.peak_mbps:.2f}",
            format_duration(res.elapsed_seconds),
            f"{res.connections}×{res.pipeline_depth}",
            dc_badge,
        ]
        if show_telemetry:
            row.append(_format_telemetry_notes(res) or "—")
        row.append(status_cell)
        table.add_row(*row)

    for backend_name, error_msg in comparison.errors.items():
        err_row = [
            backend_name,
            "—",
            "—",
            "—",
            "—",
            "—",
            f"[red]{error_msg}[/red]",
        ]
        if show_telemetry:
            err_row.append("—")
        err_row.append("[bold red]ERROR[/bold red]")
        table.add_row(*err_row)

    return table


def render_batch_summary(
    results: Sequence[DownloadResult],
    errors: Mapping[str, str] | Sequence[tuple[str, str]],
    total_elapsed: float,
    goal_mbs: float = 16.0,
) -> Table:
    """Build a Rich Table summarizing a multi-target batch download run."""
    if isinstance(errors, Mapping):
        error_items = list(errors.items())
    else:
        error_items = list(errors)

    downloaded = [r for r in results if not r.extra.get("skipped")]
    skipped = [r for r in results if r.extra.get("skipped")]

    total_bytes = sum(r.total_bytes for r in downloaded)
    total_resumed = sum(r.resumed_bytes for r in downloaded)
    transferred_bytes = max(0, total_bytes - total_resumed)
    safe_elapsed = max(total_elapsed, 1e-6)
    agg_bps = (transferred_bytes if transferred_bytes > 0 else total_bytes) / safe_elapsed

    title_parts = [f"{len(downloaded)} downloaded"]
    if skipped:
        title_parts.append(f"{len(skipped)} skipped")
    if error_items:
        title_parts.append(f"{len(error_items)} failed")

    caption_parts = [
        f"Total: {format_bytes(total_bytes)} in {format_duration(total_elapsed)}",
        f"Aggregate: {format_speed_mbs(agg_bps)} ({format_speed_mibs(agg_bps)})",
        f"Goal: >= {goal_mbs:.1f} MB/s",
    ]
    if total_resumed > 0:
        caption_parts.append(f"Resumed: +{format_bytes(total_resumed)}")

    table = Table(
        title=f"Batch Download Summary ({', '.join(title_parts)})",
        caption=" | ".join(caption_parts),
        show_lines=True,
        header_style="bold cyan",
    )
    table.add_column("Target", style="bold", overflow="fold")
    table.add_column("Backend", style="cyan", no_wrap=True)
    table.add_column("File", overflow="fold")
    table.add_column("Size", justify="right", no_wrap=True)
    table.add_column("Avg MB/s", justify="right", no_wrap=True)
    table.add_column("Time", justify="right", no_wrap=True)
    table.add_column("Status", justify="center", no_wrap=True)

    for res in results:
        target_label = str(res.extra.get("target") or res.file_name)
        fallback_from = res.extra.get("fallback_from")
        backend_cell = f"{res.backend} (←{fallback_from})" if fallback_from else res.backend
        if res.extra.get("skipped"):
            table.add_row(
                target_label,
                backend_cell,
                res.file_name,
                format_bytes(res.total_bytes) if res.total_bytes > 0 else "—",
                "—",
                "—",
                "[bold cyan]SKIPPED[/bold cyan]",
            )
            continue

        passed = res.average_mbs_decimal >= goal_mbs
        status_cell = (
            "[bold green]PASS[/bold green]" if passed else "[bold yellow]BELOW[/bold yellow]"
        )
        avg_cell = (
            f"[bold green]{res.average_mbs_decimal:.2f}[/bold green]"
            if passed
            else f"{res.average_mbs_decimal:.2f}"
        )
        file_cell = res.file_name
        notes = _format_telemetry_notes(res)
        if notes:
            file_cell = f"{file_cell} [dim]({notes})[/dim]"
        table.add_row(
            target_label,
            backend_cell,
            file_cell,
            format_bytes(res.total_bytes),
            avg_cell,
            format_duration(res.elapsed_seconds),
            status_cell,
        )

    for target_raw, error_msg in error_items:
        table.add_row(
            target_raw,
            "—",
            f"[red]{error_msg}[/red]",
            "—",
            "—",
            "—",
            "[bold red]ERROR[/bold red]",
        )

    return table


def render_media_table(items: list[MediaItem]) -> Table:
    """Build a Rich Table of Saved Messages media with copy-pasteable ``me:<id>`` targets."""
    table = Table(
        title="Saved Messages Media (copy target into `tgdl download` or `tgdl bench`)",
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("Target", style="bold green", no_wrap=True)
    table.add_column("Filename", style="white", overflow="fold")
    table.add_column("Size", justify="right", style="cyan", no_wrap=True)
    table.add_column("Type", style="magenta", no_wrap=True)
    table.add_column("MIME / Caption", style="dim", overflow="fold")

    for item in items:
        target_str = item.link_hint or f"me:{item.message_id}"
        details = item.mime_type
        if item.caption:
            clean_caption = " ".join(item.caption.split())
            if len(clean_caption) > 48:
                clean_caption = f"{clean_caption[:45]}..."
            details = f"{details} — {clean_caption}" if details else clean_caption
        table.add_row(
            target_str,
            item.file_name,
            format_bytes(item.file_size),
            item.media_type,
            details or "—",
        )

    return table


def render_topics_table(chat_label: str, topics: Sequence[ForumTopicInfo]) -> Table:
    """Build a Rich Table listing Forum Topics with copy-pasteable ``--topic`` hints."""
    table = Table(
        title=f"Forum Topics — {chat_label} ({len(topics)} topic{'s' if len(topics) != 1 else ''})",
        caption=f"Tip: tgdl batch --chat {chat_label} --topic <id-or-name>",
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("Topic ID", justify="right", style="bold green", no_wrap=True)
    table.add_column("Name", style="bold white", overflow="fold")
    table.add_column("Status", justify="center", no_wrap=True)
    table.add_column("CLI Hint", style="cyan", overflow="fold")

    for topic in topics:
        status_parts: list[str] = []
        if topic.is_pinned:
            status_parts.append("[bold cyan]Pinned[/bold cyan]")
        if topic.is_closed:
            status_parts.append("[red]Closed[/red]")
        status_cell = ", ".join(status_parts) if status_parts else "[dim]Open[/dim]"

        safe_name = topic.name.replace('"', '\\"')
        hint = f'--topic {topic.id}  [dim](or --topic "{safe_name}")[/dim]'
        table.add_row(str(topic.id), topic.name, status_cell, hint)

    return table


def render_dry_run_preview(items: Sequence[MediaItem], *, max_rows: int = 30) -> Table:
    """Build a Rich Table previewing matched media items for ``--dry-run`` without downloading."""
    total_count = len(items)
    total_bytes = sum(max(0, int(it.file_size)) for it in items)

    per_source: dict[str, list[int]] = {}
    for item in items:
        label = item.source_label or (str(item.chat_id) if item.chat_id else "targets")
        bucket = per_source.setdefault(label, [0, 0])
        bucket[0] += 1
        bucket[1] += max(0, int(item.file_size))

    caption_parts: list[str] = []
    if per_source:
        source_chunks = [
            f"{src}: {cnt} ({format_bytes(sz)})" if sz > 0 else f"{src}: {cnt}"
            for src, (cnt, sz) in per_source.items()
        ]
        caption_parts.append("Sources: " + " | ".join(source_chunks))
    if total_count > max_rows:
        caption_parts.append(f"Showing first {max_rows} of {total_count} files")

    size_badge = f", {format_bytes(total_bytes)}" if total_bytes > 0 else ""
    table = Table(
        title=(
            f"Dry-Run Preview — {total_count} matched file{'s' if total_count != 1 else ''}"
            f"{size_badge}"
        ),
        caption=" • ".join(caption_parts) if caption_parts else None,
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("#", justify="right", style="dim", no_wrap=True)
    table.add_column("Source", style="cyan", overflow="fold")
    table.add_column("Target", style="green", no_wrap=True)
    table.add_column("Filename", style="white", overflow="fold")
    table.add_column("Size", justify="right", style="cyan", no_wrap=True)
    table.add_column("Type", style="magenta", no_wrap=True)
    table.add_column("Date", style="dim", no_wrap=True)

    for idx, item in enumerate(items[: max(0, max_rows)], start=1):
        source_cell = item.source_label or (str(item.chat_id) if item.chat_id else "—")
        target_cell = item.link_hint or f"{item.chat_id}:{item.message_id}"
        size_cell = format_bytes(item.file_size) if item.file_size > 0 else "—"
        if item.date is not None:
            dt = datetime.datetime.fromtimestamp(item.date, tz=datetime.UTC)
            date_cell = dt.strftime("%Y-%m-%d")
        else:
            date_cell = "—"
        table.add_row(
            str(idx),
            source_cell,
            target_cell,
            item.file_name or "—",
            size_cell,
            item.media_type or "—",
            date_cell,
        )

    return table


class BatchProgressDisplay:
    """Rich live aggregate progress display for concurrent SQLite batch downloads."""

    def __init__(
        self,
        *,
        run_id: str,
        backend: str,
        concurrency: int,
        console: Console | None = None,
    ) -> None:
        self.run_id = run_id
        self.backend = backend
        self.concurrency = concurrency
        self.console = console or Console()
        self._progress = Progress(
            SpinnerColumn(),
            TextColumn("[bold cyan]{task.description}[/bold cyan]"),
            BarColumn(bar_width=None),
            TextColumn("[progress.percentage]{task.percentage:>5.1f}%"),
            TextColumn("{task.fields[counts]}"),
            TextColumn("{task.fields[speed]}"),
            TimeRemainingColumn(),
            TextColumn("{task.fields[active]}"),
            console=self.console,
            transient=False,
            refresh_per_second=8,
        )
        self._task_id: TaskID | None = None

    def __enter__(self) -> BatchProgressDisplay:
        self._progress.start()
        self._task_id = self._progress.add_task(
            f"batch:{self.run_id} ({self.backend} ×{self.concurrency})",
            total=1,
            completed=0,
            counts="0/0 files",
            speed="starting...",
            active="",
        )
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._progress.stop()

    def update(self, snap: object) -> None:
        """Accept a ``BatchProgressSnapshot`` and update the live Rich progress bar."""
        if self._task_id is None:
            return
        total = max(1, int(getattr(snap, "total_files", 0)))
        done = int(getattr(snap, "completed_files", 0)) + int(getattr(snap, "skipped_files", 0))
        failed = int(getattr(snap, "failed_files", 0))
        active = int(getattr(snap, "in_flight_files", 0))
        dl_bytes = int(getattr(snap, "session_downloaded_bytes", 0))
        inst_bps = float(getattr(snap, "instant_bps", 0.0))
        avg_bps = float(getattr(snap, "average_bps", 0.0))
        peak_bps = float(getattr(snap, "peak_bps", 0.0))
        interrupted = bool(getattr(snap, "interrupted", False))
        active_items = getattr(snap, "active_items", None)

        counts = f"[bold]{done}/{total}[/bold] files [dim](act:{active}"
        if failed:
            counts += f" [red]err:{failed}[/red]"
        counts += ")[/dim]"

        speed = (
            f"[bold green]{format_speed_mbs(inst_bps)}[/bold green] "
            f"[dim](avg {format_speed_mbs(avg_bps)} | peak {format_speed_mibs(peak_bps)} | "
            f"{format_bytes(dl_bytes)})[/dim]"
        )
        if interrupted:
            speed += " [bold yellow]stopping...[/bold yellow]"

        active_str = ""
        if isinstance(active_items, Mapping) and active_items:
            max_shown = 3
            names: list[str] = []
            for key, ev in active_items.items():
                raw_name = (getattr(ev, "file_name", "") or str(key)).strip()
                if raw_name:
                    names.append(_truncate_filename(raw_name, max_len=24))
            if names:
                shown = names[:max_shown]
                extra_cnt = len(names) - len(shown)
                suffix = f" +{extra_cnt}" if extra_cnt > 0 else ""
                active_str = f"[dim]({rich_escape(', '.join(shown) + suffix)})[/dim]"

        self._progress.update(
            self._task_id,
            total=total,
            completed=min(done + failed, total),
            counts=counts,
            speed=speed,
            active=active_str,
        )

    def __call__(self, snap: object) -> None:
        self.update(snap)


def render_batch_run_report(report: object, goal_mbs: float = 16.0) -> Panel:
    """Render a Rich summary panel for a SQLite-backed ``BatchRunReport``."""
    stats = report.stats
    avg_mbs = float(getattr(report, "average_mbs_decimal", 0.0))
    avg_mibs = float(getattr(report, "average_mbps", 0.0))
    peak_mibs = float(getattr(report, "peak_mbps", 0.0))
    elapsed = float(getattr(report, "elapsed_seconds", 0.0))
    session_bytes = int(getattr(report, "session_bytes", 0))
    interrupted = bool(getattr(report, "interrupted", False))
    passed = avg_mbs >= goal_mbs

    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold cyan", no_wrap=True)
    grid.add_column()

    status_badge = (
        "[bold yellow]PAUSED (CHECKPOINTED)[/bold yellow]"
        if interrupted
        else (
            "[bold green]COMPLETED[/bold green]"
            if stats.failed == 0
            else "[bold yellow]COMPLETED WITH ERRORS[/bold yellow]"
        )
    )
    goal_badge = (
        f"[bold green]PASS[/bold green] (≥ {goal_mbs:.1f} MB/s)"
        if passed
        else (
            "[dim]N/A (no bytes downloaded)[/dim]"
            if session_bytes == 0
            else f"[bold yellow]BELOW[/bold yellow] (< {goal_mbs:.1f} MB/s)"
        )
    )

    grid.add_row("Job / Run ID", f"{report.run_id} ({status_badge})")
    grid.add_row("Backend", str(report.backend))
    grid.add_row(
        "Queue Progress",
        f"[bold green]{stats.completed}[/bold green] completed, "
        f"[cyan]{stats.skipped}[/cyan] skipped, "
        f"[red]{stats.failed}[/red] failed, "
        f"[yellow]{stats.pending}[/yellow] pending / {stats.total} total",
    )
    grid.add_row(
        "Session Data",
        f"{format_bytes(session_bytes)} in {format_duration(elapsed)}",
    )
    grid.add_row(
        "Aggregate Speed",
        f"[bold]{avg_mbs:.2f} MB/s[/bold] ({avg_mibs:.2f} MiB/s) | Peak: {peak_mibs:.2f} MiB/s",
    )
    grid.add_row("Speed Goal", goal_badge)
    grid.add_row("Output Dir", str(report.output_dir))
    grid.add_row("State DB", str(report.state_db))

    if stats.pending > 0 or stats.failed > 0:
        hint = f"tgdl batch --job {report.run_id} --state-db {report.state_db}"
        if stats.failed > 0:
            hint += " --retry-failed"
        grid.add_row("Resume Cmd", f"[cyan]{hint}[/cyan]")

    border = "yellow" if interrupted or stats.failed > 0 else "green"
    return Panel(grid, title="SQLite Batch Download Summary", border_style=border)


__all__ = [
    "MB_DECIMAL",
    "MIB",
    "BatchProgressDisplay",
    "DownloadProgressDisplay",
    "RenderableType",
    "format_bytes",
    "format_dc_badge",
    "format_duration",
    "format_speed_mbs",
    "format_speed_mibs",
    "render_account_status",
    "render_batch_run_report",
    "render_batch_summary",
    "render_benchmark_table",
    "render_download_summary",
    "render_dry_run_preview",
    "render_media_table",
    "render_qr_terminal",
    "render_topics_table",
]
