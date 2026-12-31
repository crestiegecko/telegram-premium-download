# Contributing

Bug reports and pull requests are welcome. For a bug, include the output of `tgdl doctor` with anything private removed. Never share your API hash or session files.

## Set up

```bash
git clone https://github.com/crestiegecko/telegram-premium-download.git
cd telegram-premium-download
uv sync --group dev
```

## Check your change

```bash
uv run pytest
uvx ruff check src tests
uvx ruff format --check src tests
```

The tests run offline and don't need a Telegram account.

## Release

1. Update `__version__` in `src/telegram_premium_download/__init__.py` and add an entry to `CHANGELOG.md`.
2. Merge to `main` and wait for CI to pass.
3. Publish a GitHub release tagged `v<version>`. The release workflow tests, builds and uploads the package to PyPI.
