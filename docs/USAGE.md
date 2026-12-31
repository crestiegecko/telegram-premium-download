# Command-line guide

Run any command with `--help` to see all its options.

| Command | What it does |
| :--- | :--- |
| `tgdl pick` | Browse chats and choose files interactively |
| `tgdl download` | Download messages, ranges or albums |
| `tgdl batch` | Download whole channels or topics as a resumable job |
| `tgdl topics` | List the topics in a forum group |
| `tgdl list` | List recent files in Saved Messages |
| `tgdl auth` | Sign in |
| `tgdl whoami` | Show the signed-in account and its Premium status |
| `tgdl doctor` | Check your setup |
| `tgdl bench` | Compare the two engines |

## Choosing what to download

| Target | Example |
| :--- | :--- |
| Public message | `https://t.me/channel_name/1234` or `@channel_name:1234` |
| Private chat message | `https://t.me/c/1234567890/42` |
| Forum topic message | `https://t.me/channel_name/7/1234` |
| Saved Messages | `me:42` |
| Numeric chat ID | `-1001234567890:42` |

To download a range, replace the message ID with `first-last`, such as `@channel_name:100-150` or `me:50-60`. Both ends are included.

## Download messages

```bash
# One file, to a folder of your choice
tgdl download me:42 --out ./downloads

# A range, six files at a time
tgdl download @channel_name:100-150 --concurrency 6 --continue-on-error --skip-existing

# Every photo and video in an album
tgdl download https://t.me/channel_name/1234 --album

# Preview the targets without downloading
tgdl download @channel_name:100-110 --dry-run

# Targets from a file, one per line (lines starting with # are ignored)
tgdl download --from-file targets.txt --concurrency 4
```

Interrupted downloads resume when you run the same command again.

If two messages in one run have the same file name, the first keeps it and the next is saved as `video_<message_id>.mp4`. A name you set with `--filename` is used as given.

## Download channels and topics

`tgdl batch` scans one or more chats and saves its queue to disk. Press `Ctrl+C` to stop, then run it again with the same `--job` name to continue.

```bash
# Two channels, each in its own subfolder
tgdl batch --chat @channel_a --chat @channel_b --by-chat --job archive

# Two topics in a forum group
tgdl batch --chat @forum_group --topic "Movies" --topic "Series" --by-chat --job forum

# Part of a channel
tgdl batch --chat @channel_name --min-id 1000 --max-id 5000 --job part

# Retry the files that failed
tgdl batch --job archive --retry-failed
```

To find topic names and IDs, run `tgdl topics @forum_group`.

### Filters

| Option | Keeps |
| :--- | :--- |
| `--include "*.mp4,*.mkv"` | Matching file names |
| `--exclude "*sample*"` | Everything except matching names |
| `--media-types video,document` | These kinds of media |
| `--min-size 10MB`, `--max-size 4GB` | Files in this size range |
| `--after 2026-01-01`, `--before 2026-12-31` | Files posted in this period, including both days (UTC) |
| `--match "4K"` | Files with this text in the name or caption |

Add `--dry-run` to see what matches, and how large it is, before downloading:

```bash
tgdl batch --chat @channel_name --include "*.mp4,*.mkv" --min-size 100MB --dry-run
```

## Choosing an engine

By default, `tgdl` picks an engine for you and switches to the other if a download fails for a temporary reason. Use `--backend mtproto` or `--backend tdlib` to choose one yourself.

To compare them on your own connection, use a file larger than 100 MB:

```bash
tgdl bench me:42
```

The defaults suit most connections. To tune the MTProto engine, see [Configuration](CONFIGURATION.md) and the measurements in [Benchmarks](BENCHMARKS.md).
