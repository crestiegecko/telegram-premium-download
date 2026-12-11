"""Interactive Rich terminal picker for browsing Telegram chats, topics, and files.

Lets users visually choose:
  - Individual files from any chat, channel, group, Forum Topic, or Saved Messages
    (picking single numbers like ``3``, lists/ranges like ``1, 3, 5-10``, or ``all``)
  - Optional quick filters (glob patterns like ``*.mp4``, minimum size like ``50MB``,
    or filename/caption search)
  - Direct link / message-ID range downloads (with optional album expansion)
  - Output folder and concurrency settings, followed by a live Rich speed bar.
"""

from __future__ import annotations

import datetime
import time
from collections.abc import Callable, Sequence
from pathlib import Path

from rich.console import Console
from rich.panel import Panel
from rich.prompt import Prompt
from rich.table import Table

from .config import parse_size_bytes
from .models import ChatSummary, DownloadResult, ForumTopicInfo, MediaFilter, MediaItem
from .progress import (
    BatchProgressDisplay,
    DownloadProgressDisplay,
    format_bytes,
    render_batch_run_report,
    render_batch_summary,
    render_download_summary,
)
from .protocol import expand_target_spec, parse_target
from .sdk import TelegramDownloader

PromptFn = Callable[[str, str], str]


def parse_selection(expr: str, max_index: int) -> list[int]:
    """Parse a user selection string into sorted, deduplicated 1-based indices.

    Examples (with ``max_index=10``):
      - ``"all"`` or ``"*"`` -> ``[1, 2, ..., 10]``
      - ``"3"`` -> ``[3]``
      - ``"1, 3, 5-8"`` -> ``[1, 3, 5, 6, 7, 8]``
    """
    if max_index <= 0:
        return []
    text = expr.strip().lower()
    if not text:
        raise ValueError("Selection cannot be empty.")
    if text in ("all", "*"):
        return list(range(1, max_index + 1))

    chosen: set[int] = set()
    for part in text.replace(" ", ",").split(","):
        token = part.strip()
        if not token:
            continue
        if "-" in token:
            pieces = token.split("-", 1)
            if len(pieces) != 2 or not pieces[0].isdigit() or not pieces[1].isdigit():
                raise ValueError(f"Invalid range {token!r}. Expected e.g. '1-5'.")
            start, end = int(pieces[0]), int(pieces[1])
            if end < start:
                start, end = end, start
            if start < 1 or end > max_index:
                raise ValueError(f"Range {token!r} is out of bounds (1..{max_index}).")
            chosen.update(range(start, end + 1))
        else:
            if not token.isdigit():
                raise ValueError(
                    f"Invalid selection {token!r}. Use numbers like '1, 3, 5-8' or 'all'."
                )
            idx = int(token)
            if idx < 1 or idx > max_index:
                raise ValueError(f"Index {idx} is out of bounds (1..{max_index}).")
            chosen.add(idx)

    if not chosen:
        raise ValueError("No valid indices selected.")
    return sorted(chosen)


def _format_short_date(ts: float | None) -> str:
    if ts is None:
        return "—"
    try:
        return datetime.datetime.fromtimestamp(ts, tz=datetime.UTC).strftime("%Y-%m-%d")
    except (OSError, OverflowError, ValueError):
        return "—"


def render_chats_table(chats: Sequence[ChatSummary]) -> Table:
    """Render a numbered Rich table of chats, channels, groups, and Saved Messages."""
    table = Table(
        title=f"Your Telegram Chats & Channels ({len(chats)})",
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("#", justify="right", style="bold yellow", no_wrap=True)
    table.add_column("Title", style="bold", overflow="fold")
    table.add_column("Handle / ID", style="cyan", no_wrap=True)
    table.add_column("Type", style="magenta", no_wrap=True)

    for idx, ch in enumerate(chats, start=1):
        handle = f"@{ch.username}" if ch.username else str(ch.chat_ref)
        ctype = f"{ch.chat_type} [green](topics)[/green]" if ch.is_forum else ch.chat_type
        table.add_row(str(idx), ch.title, handle, ctype)
    return table


def render_numbered_topics_table(chat_title: str, topics: Sequence[ForumTopicInfo]) -> Table:
    """Render a numbered Rich table of Forum Topics for interactive selection."""
    table = Table(
        title=f"Forum Topics in {chat_title}",
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("#", justify="right", style="bold yellow", no_wrap=True)
    table.add_column("Topic Name", style="bold", overflow="fold")
    table.add_column("Topic ID", style="cyan", justify="right", no_wrap=True)
    table.add_column("Status", no_wrap=True)

    table.add_row("0", "[italic]All topics (entire group)[/italic]", "—", "—")
    for idx, t in enumerate(topics, start=1):
        flags = []
        if t.is_pinned:
            flags.append("[green]pinned[/green]")
        if t.is_closed:
            flags.append("[dim]closed[/dim]")
        table.add_row(str(idx), t.name, str(t.id), " ".join(flags) or "open")
    return table


def render_numbered_files_table(
    source_title: str,
    items: Sequence[MediaItem],
    *,
    max_rows: int = 50,
) -> Table:
    """Render a numbered Rich table of downloadable media files for selection."""
    total_size = sum(max(0, it.file_size) for it in items)
    shown = items[:max_rows]
    caption = (
        f"Showing {len(shown)} of {len(items)} files | Total size: {format_bytes(total_size)} | "
        "Select e.g. '1', '1,3,5-10', 'all', or 'b' to go back"
    )
    table = Table(
        title=f"Files in {source_title}",
        caption=caption,
        header_style="bold cyan",
        show_lines=False,
    )
    table.add_column("#", justify="right", style="bold yellow", no_wrap=True)
    table.add_column("Filename", style="bold", overflow="fold")
    table.add_column("Size", justify="right", style="green", no_wrap=True)
    table.add_column("Type", style="magenta", no_wrap=True)
    table.add_column("Date", style="dim", no_wrap=True)

    for idx, it in enumerate(shown, start=1):
        table.add_row(
            str(idx),
            it.file_name,
            format_bytes(it.file_size),
            it.media_type,
            _format_short_date(it.date),
        )
    return table


def _default_prompt(console: Console) -> PromptFn:
    def _ask(label: str, default: str = "") -> str:
        if default:
            return Prompt.ask(label, default=default, console=console).strip()
        return Prompt.ask(label, console=console).strip()

    return _ask


async def _prompt_media_filter(ask: PromptFn, console: Console) -> MediaFilter | None:
    """Optionally ask the user for quick file filters (glob, min size, search)."""
    want = ask("Filter files before listing? [y/N]", "n").lower()
    if want not in ("y", "yes"):
        return None

    include_raw = ask("Filename pattern(s) (e.g. *.mp4,*.zip — blank for any)", "")
    min_size_raw = ask("Minimum file size (e.g. 50MB — blank for any)", "")
    match_raw = ask("Text in filename/caption (blank for any)", "")

    include_globs = [p.strip() for p in include_raw.split(",") if p.strip()] if include_raw else []
    min_size: int | None = None
    if min_size_raw:
        try:
            min_size = parse_size_bytes(min_size_raw)
        except ValueError as exc:
            console.print(f"[yellow]{exc} — ignoring size filter.[/yellow]")

    flt = MediaFilter(
        include_globs=include_globs,
        min_size=min_size,
        match_text=match_raw or None,
    )
    return flt if flt.is_active else None


async def _download_selected_targets(
    dl: TelegramDownloader,
    targets: Sequence[str],
    *,
    output_dir: Path,
    concurrency: int,
    album: bool,
    console: Console,
    goal_mbs: float = 16.0,
) -> list[DownloadResult]:
    """Download 1 or more targets with pretty Rich progress and summary output."""
    if not targets:
        return []

    if len(targets) == 1 and not album:
        t = parse_target(targets[0])
        with DownloadProgressDisplay(
            backend=dl.settings.default_backend,
            file_name=t.raw,
            console=console,
        ) as progress_ui:
            res = await dl.download(t, output_dir, on_progress=progress_ui)
        assert isinstance(res, DownloadResult)
        console.print()
        console.print(render_download_summary(res, goal_mbs=goal_mbs))
        return [res]

    if len(targets) == 1 and album:
        console.print(f"[cyan]Expanding album for {targets[0]}...[/cyan]")
        t0 = time.monotonic()
        res_list = await dl.download(targets[0], output_dir, album=True)
        elapsed = time.monotonic() - t0
        console.print()
        console.print(render_batch_summary(res_list, {}, elapsed, goal_mbs=goal_mbs))
        return res_list

    # Multi-file concurrent download over one warm socket.
    t0 = time.monotonic()
    console.print(
        f"[cyan]Downloading {len(targets)} file(s) concurrently (×{concurrency}) "
        f"into {output_dir}...[/cyan]"
    )
    results = await dl.download_many(
        targets,
        output_dir=output_dir,
        concurrency=concurrency,
        continue_on_error=True,
    )
    elapsed = time.monotonic() - t0
    console.print()
    console.print(render_batch_summary(results, {}, elapsed, goal_mbs=goal_mbs))
    return results


async def run_interactive_picker(
    dl: TelegramDownloader,
    *,
    default_out: Path,
    default_concurrency: int = 4,
    console: Console | None = None,
    prompt_fn: PromptFn | None = None,
    goal_mbs: float = 16.0,
) -> None:
    """Run the interactive Rich menu loop for browsing chats, topics, and files."""
    con = console or Console()
    ask = prompt_fn or _default_prompt(con)

    me = await dl.whoami()
    premium_badge = (
        "[bold green]Premium ✓[/bold green]" if me.is_premium else "[yellow]Free[/yellow]"
    )
    user_label = f"@{me.username}" if me.username else (me.full_name or str(me.user_id or ""))

    con.print(
        Panel(
            f"[bold]Account:[/bold] {user_label} ({premium_badge})\n"
            f"[bold]Engine:[/bold] {me.backend} ({me.engine_version}) — "
            f"[cyan]1×32 @ 512 KiB media_only[/cyan]\n"
            f"[bold]Output Dir:[/bold] {default_out}",
            title="tgdl Interactive Downloader",
            border_style="cyan",
        )
    )

    while True:
        con.print(
            "\n[bold cyan]What would you like to download?[/bold cyan]\n"
            "  [bold yellow]1[/bold yellow]  Browse a channel / group / Saved Messages & pick files\n"
            "  [bold yellow]2[/bold yellow]  Paste individual file link(s) or message range\n"
            "  [bold yellow]3[/bold yellow]  Full channel / multi-topic SQLite batch download\n"
            "  [bold yellow]q[/bold yellow]  Quit"
        )
        action = ask("Choose an option", "1").lower()
        if action in ("q", "quit", "exit"):
            con.print("[dim]Bye![/dim]")
            return

        if action == "2":
            raw_links = ask(
                "Paste link(s) or range (space/comma separated, e.g. https://t.me/chan/100-110)",
                "",
            )
            if not raw_links:
                continue
            tokens = [tok.strip() for tok in raw_links.replace(",", " ").split() if tok.strip()]
            expanded: list[str] = []
            try:
                for tok in tokens:
                    for parsed in expand_target_spec(tok):
                        expanded.append(parsed.raw)
            except ValueError as exc:
                con.print(f"[bold red]Invalid link:[/bold red] {exc}")
                continue

            out_str = ask("Output folder", str(default_out))
            album = False
            if len(expanded) == 1:
                album = ask("Expand album if grouped media? [y/N]", "n").lower() in ("y", "yes")
            conc = default_concurrency
            if len(expanded) > 1:
                conc_raw = ask("Concurrent downloads (1-16)", str(default_concurrency))
                conc = max(1, min(16, int(conc_raw))) if conc_raw.isdigit() else default_concurrency

            await _download_selected_targets(
                dl,
                expanded,
                output_dir=Path(out_str).expanduser(),
                concurrency=conc,
                album=album,
                console=con,
                goal_mbs=goal_mbs,
            )
            continue

        if action in ("1", "3"):
            con.print("[cyan]Loading your chats & channels...[/cyan]")
            try:
                chats = await dl.list_chats(limit=40)
            except Exception as exc:
                con.print(
                    f"[yellow]Could not list dialogs ({exc}); enter a chat handle/link directly.[/yellow]"
                )
                chats = []

            if chats:
                con.print(render_chats_table(chats))

            chat_choice = ask(
                "Pick chat # (or paste @username / https://t.me/... / 'me', 'b' to go back)",
                "1" if chats else "me",
            )
            if chat_choice.lower() in ("b", "back", "q"):
                continue

            selected_chat: ChatSummary | None = None
            chat_ref: str | int = chat_choice
            chat_title = chat_choice
            if chat_choice.isdigit() and chats:
                idx = int(chat_choice)
                if 1 <= idx <= len(chats):
                    selected_chat = chats[idx - 1]
                    chat_ref = selected_chat.chat_ref
                    chat_title = selected_chat.title
                else:
                    con.print(f"[red]Invalid chat number (1..{len(chats)}).[/red]")
                    continue

            # Check for Forum Topics if the chat is a forum (or user pasted a public group).
            chosen_topics: list[str | int | None] = [None]
            if selected_chat is None or selected_chat.is_forum:
                try:
                    topics = await dl.list_topics(chat_ref)
                except Exception:
                    topics = []
                if topics:
                    con.print(render_numbered_topics_table(chat_title, topics))
                    t_sel = ask(
                        "Pick topic # (0 = all topics, or e.g. '1' / '1,3')",
                        "0",
                    )
                    if t_sel.strip() != "0":
                        try:
                            t_indices = parse_selection(t_sel, len(topics))
                            chosen_topics = [topics[i - 1].name for i in t_indices]
                        except ValueError as exc:
                            con.print(f"[red]{exc}[/red]")
                            continue

            media_filter = await _prompt_media_filter(ask, con)
            out_str = ask("Output folder", str(default_out))
            out_dir = Path(out_str).expanduser()

            if action == "3":
                # Full SQLite crash-safe batch mode!
                job_name = ask("Batch job name (for resume)", "picked_batch")
                conc_raw = ask("Concurrent files (1-16)", str(default_concurrency))
                conc = max(1, min(16, int(conc_raw))) if conc_raw.isdigit() else default_concurrency
                by_chat = ask(
                    "Organize into subfolders by channel/topic? [Y/n]", "y"
                ).lower() not in (
                    "n",
                    "no",
                )
                with BatchProgressDisplay(
                    run_id=job_name,
                    backend=me.backend,
                    concurrency=conc,
                    console=con,
                ) as disp:
                    report = await dl.download_chat(
                        chats=[chat_ref],
                        topics=None if chosen_topics == [None] else chosen_topics,
                        output_dir=out_dir,
                        job=job_name,
                        concurrency=conc,
                        media_filter=media_filter,
                        organize_by_chat=by_chat,
                        dedupe_names=True,
                        skip_existing=True,
                        on_progress=disp,
                    )
                con.print()
                con.print(render_batch_run_report(report, goal_mbs=goal_mbs))
                continue

            # Action 1: Scan & interactively pick individual files!
            limit_raw = ask("How many recent matching files to list?", "30")
            scan_limit = max(1, int(limit_raw)) if limit_raw.isdigit() else 30

            all_items: list[MediaItem] = []
            for topic_val in chosen_topics:
                t_label = f" / {topic_val}" if topic_val is not None else ""
                con.print(f"[cyan]Scanning {chat_title}{t_label}...[/cyan]")
                found = await dl.list_media(
                    chat_ref,
                    topic=topic_val,
                    limit=scan_limit,
                    media_filter=media_filter,
                )
                all_items.extend(found)

            if not all_items:
                con.print("[yellow]No downloadable media files matched.[/yellow]")
                continue

            con.print(render_numbered_files_table(chat_title, all_items, max_rows=scan_limit))
            file_sel = ask(
                "Pick file(s) to download (e.g. '1', '1,3,5-8', 'all', or 'b' to go back)", "1"
            )
            if file_sel.lower() in ("b", "back", "q"):
                continue

            try:
                indices = parse_selection(file_sel, len(all_items))
            except ValueError as exc:
                con.print(f"[bold red]{exc}[/bold red]")
                continue

            picked_targets = [
                all_items[i - 1].link_hint
                or f"{all_items[i - 1].chat_id}:{all_items[i - 1].message_id}"
                for i in indices
            ]
            conc = 1
            if len(picked_targets) > 1:
                conc_raw = ask("Concurrent downloads (1-16)", str(default_concurrency))
                conc = max(1, min(16, int(conc_raw))) if conc_raw.isdigit() else default_concurrency

            await _download_selected_targets(
                dl,
                picked_targets,
                output_dir=out_dir,
                concurrency=conc,
                album=False,
                console=con,
                goal_mbs=goal_mbs,
            )
        else:
            con.print("[yellow]Please choose 1, 2, 3, or q.[/yellow]")


__all__ = [
    "parse_selection",
    "render_chats_table",
    "render_numbered_files_table",
    "render_numbered_topics_table",
    "run_interactive_picker",
]
