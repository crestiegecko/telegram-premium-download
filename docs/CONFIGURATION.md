# Configuration

Settings come from environment variables or a `.env` file. `tgdl` reads `~/.config/tgdl/.env` first, then lets a `.env` in the current folder override it. Run `tgdl doctor` to see which one is active.

## Main settings

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `TG_API_ID`, `TG_API_HASH` | required | Your credentials from [my.telegram.org/apps](https://my.telegram.org/apps) |
| `TG_DEFAULT_BACKEND` | `auto` | Engine to use: `auto`, `mtproto` or `tdlib` |
| `TG_DOWNLOAD_DIR` | `downloads` | Where files are saved |
| `TG_DATA_DIR` | see below | Where sessions and job queues are stored |

`TG_DATA_DIR` defaults to `.tgdl_data` when the current folder has a `.env`, and to `~/.local/share/tgdl` when you use the shared config file. Keep this folder private: its session files give access to your Telegram account.

## MTProto engine

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `TG_MTPROTO_CONNECTIONS` | `1` | Connections per download, 1–16. More than one can cause resets |
| `TG_MTPROTO_PIPELINE` | `32` | Requests in flight per connection, 1–64 |
| `TG_MTPROTO_CHUNK_SIZE` | `524288` | Bytes per request, a power of two from 4096 to 1048576 |
| `TG_MTPROTO_USE_MEDIA_DC` | `true` | Use the dedicated media servers |
| `TG_MTPROTO_ALLOW_CDN` | `true` | Follow redirects to Telegram's CDN |
| `TG_MTPROTO_OBFUSCATED` | `true` | Use the obfuscated transport |
| `TG_MTPROTO_ADAPTIVE_WINDOW` | `true` | Adjust the number of requests to network conditions |
| `TG_MTPROTO_HEDGING` | `true` | Repeat slow requests near the end of a file |
| `TG_MTPROTO_RESUME` | `true` | Save progress so downloads can resume |
| `TG_MTPROTO_STREAM_LIMIT` | `4194304` | Read buffer size in bytes |
| `TG_MTPROTO_RCVBUF` | `4194304` | Socket receive buffer in bytes |

## TDLib engine

| Setting | Default | What it does |
| :--- | :--- | :--- |
| `TG_TDLIB_STALL_TIMEOUT` | `20.0` | Seconds without progress before a download restarts |
| `TG_TDLIB_MAX_STALLS` | `3` | Restarts allowed per download |
| `TG_TDLIB_AUTO_RESTART_PREMIUM` | `true` | Restart once after a new sign-in so Premium speeds apply |
| `TG_TDLIB_LOG_VERBOSITY` | `0` | Log detail, 0–5 |
