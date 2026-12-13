"""Ротация и настройки логирования (инцидент 12.12.2026: ~3 ГБ логов за сутки)."""

from __future__ import annotations

import logging
import logging.handlers
from pathlib import Path

import pytest
import src.logging_setup as logging_setup
from src.config import (
    HISTORICAL_BROKER_LOG_BACKUP_COUNT,
    HISTORICAL_BROKER_LOG_MAX_BYTES,
)
from src.diagnostics import setup_faulthandler


def test_defaults_reasonable() -> None:
    # Порядок величин важнее точного значения: дефолт должен ограничивать
    # суммарный объём логов сотнями мегабайт, а не гигабайтами.
    assert 1024 * 1024 <= HISTORICAL_BROKER_LOG_MAX_BYTES <= 500 * 1024 * 1024
    assert 1 <= HISTORICAL_BROKER_LOG_BACKUP_COUNT <= 20


def test_setup_logging_uses_rotating_file_handler(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(logging_setup, "logs_dir", lambda: tmp_path)
    for handler in logging.root.handlers[:]:
        logging.root.removeHandler(handler)
    logging_setup.setup_logging()
    try:
        file_handlers = [
            handler
            for handler in logging.root.handlers
            if isinstance(handler, logging.handlers.RotatingFileHandler)
        ]
        assert file_handlers, "ожидается RotatingFileHandler у корневого логгера"
        handler = file_handlers[0]
        assert handler.maxBytes == HISTORICAL_BROKER_LOG_MAX_BYTES
        assert handler.backupCount == HISTORICAL_BROKER_LOG_BACKUP_COUNT
    finally:
        for handler in logging.root.handlers[:]:
            handler.close()
            logging.root.removeHandler(handler)


def test_setup_logging_rotates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Ротация должна сработать по размеру: переполнение пишется в .1, а активный
    # файл остаётся ограниченным — именно этого не хватало в инциденте.
    monkeypatch.setattr(logging_setup, "logs_dir", lambda: tmp_path)
    monkeypatch.setattr(logging_setup, "HISTORICAL_BROKER_LOG_MAX_BYTES", 1024)
    for handler in logging.root.handlers[:]:
        logging.root.removeHandler(handler)
    logging_setup.setup_logging()
    try:
        log = logging.getLogger("hbroker.test.rotation")
        line = "x" * 200 + "\n"
        for _ in range(200):  # ~40 КБ при пороге 1 КБ — гарантированно больше одной ротации
            log.warning(line)
        for handler in logging.root.handlers:
            handler.flush()
        assert (tmp_path / "hbroker.log.1").exists()
        assert (tmp_path / "hbroker.log").stat().st_size <= 1024 * 1024
    finally:
        for handler in logging.root.handlers[:]:
            handler.close()
            logging.root.removeHandler(handler)


def test_setup_logging_stderr_disabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # HISTORICAL_BROKER_LOG_STDERR=false: файл пишется, stderr-хендлера нет —
    # иначе nohup-перенаправление дублировало бы каждую запись (инцидент 12.12).
    monkeypatch.setattr(logging_setup, "logs_dir", lambda: tmp_path)
    monkeypatch.setattr(logging_setup, "HISTORICAL_BROKER_LOG_STDERR", False)
    for handler in logging.root.handlers[:]:
        logging.root.removeHandler(handler)
    logging_setup.setup_logging()
    try:
        assert not any(
            isinstance(handler, logging.StreamHandler)
            and not isinstance(handler, logging.handlers.RotatingFileHandler)
            for handler in logging.root.handlers
        )
        assert any(
            isinstance(handler, logging.handlers.RotatingFileHandler)
            for handler in logging.root.handlers
        )
    finally:
        for handler in logging.root.handlers[:]:
            handler.close()
            logging.root.removeHandler(handler)


def test_setup_faulthandler_idempotent() -> None:
    assert setup_faulthandler() is True
    assert setup_faulthandler() is True
