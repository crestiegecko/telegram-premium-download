# Changelog

## 0.5.0

First release on PyPI.

### Fixed

- Messages that share a file name no longer overwrite each other. With `--concurrency`, two such downloads could be mixed into one corrupt file. Later files are now saved as `<name>_<message_id>`.
- `--before` with a plain date now includes that whole day.
- `.env.example` named a setting that didn't exist. The right name is `TG_DEFAULT_BACKEND`.

### Changed

- `tgdl auth` signs in to both engines by default. It used to set up only TDLib, which left new users on the slower engine.

### Added

- `parse_date_timestamp(..., end_of_day=True)` for inclusive end dates in the SDK.
- A `telegram-premium-download` command, the same as `tgdl`, so `uvx telegram-premium-download` works.

## 0.4.0

First public version, on GitHub only.
