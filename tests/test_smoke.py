"""Basic package smoke tests."""

from __future__ import annotations

import telegram_premium_download


def test_version_is_defined() -> None:
    assert isinstance(telegram_premium_download.__version__, str)
    assert telegram_premium_download.__version__ != ""


def test_main_prints_version(capsys) -> None:
    telegram_premium_download.main([])
    captured = capsys.readouterr()
    assert telegram_premium_download.__version__ in captured.out
