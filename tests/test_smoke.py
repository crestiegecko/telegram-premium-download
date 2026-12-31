"""Basic package smoke tests."""

from __future__ import annotations

import telegram_premium_download
from telegram_premium_download import AccountStatus


def test_version_is_defined() -> None:
    assert isinstance(telegram_premium_download.__version__, str)
    assert telegram_premium_download.__version__ != ""


def test_main_prints_version(capsys) -> None:
    telegram_premium_download.main([])
    captured = capsys.readouterr()
    assert telegram_premium_download.__version__ in captured.out


def test_auth_signs_in_to_both_engines_by_default(monkeypatch) -> None:
    from telegram_premium_download import cli

    seen: list[str] = []

    def _record(name: str, _settings: object) -> object:
        seen.append(name)
        return _FakeEngine(name)

    monkeypatch.setenv("TG_API_ID", "1")
    monkeypatch.setenv("TG_API_HASH", "x")
    monkeypatch.setattr(cli.backends, "create_backend", _record)
    telegram_premium_download.main(["auth", "--qr"])
    assert seen == ["mtproto", "tdlib"]


class _FakeEngine:
    def __init__(self, name: str) -> None:
        self.name = name

    async def start(self) -> None: ...

    async def close(self) -> None: ...

    async def authorize(self, **_: object) -> AccountStatus:
        return AccountStatus(backend=self.name, authorized=True)
