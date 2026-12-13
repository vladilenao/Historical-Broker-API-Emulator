"""Настройка логирования во всём процессе: stderr плюс ротируемый лог-файл."""

from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler

from src.config import (
    HISTORICAL_BROKER_LOG_BACKUP_COUNT,
    HISTORICAL_BROKER_LOG_LEVEL,
    HISTORICAL_BROKER_LOG_MAX_BYTES,
    HISTORICAL_BROKER_LOG_STDERR,
)
from src.paths import logs_dir

_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def setup_logging() -> None:
    """Настраивает корневой логгер (stderr + ротируемый файл в каталоге логов).

    Запись в файл — best-effort: если каталог логов создать не удалось,
    приложение всё равно работает и пишет в stderr.

    Ротация ограничивает размер ``hbroker.log`` парой настроек из окружения
    (по умолчанию 50 МБ, до 5 архивов). Без неё за сутки активных прогонов
    лог вырастал на гигабайты — см. инцидент 12.12.2026.

    stderr-хендлер отключается через ``HISTORICAL_BROKER_LOG_STDERR=false`` —
    для запуска через nohup с перенаправлением stderr в файл, иначе каждая
    запись окажется в двух файлах сразу.
    """
    level = getattr(logging, HISTORICAL_BROKER_LOG_LEVEL.upper(), logging.INFO)
    handlers: list[logging.Handler] = []
    if HISTORICAL_BROKER_LOG_STDERR:
        handlers.append(logging.StreamHandler())
    try:
        log_dir = logs_dir()
        log_dir.mkdir(parents=True, exist_ok=True)
        handlers.append(
            RotatingFileHandler(
                log_dir / "hbroker.log",
                maxBytes=HISTORICAL_BROKER_LOG_MAX_BYTES,
                backupCount=HISTORICAL_BROKER_LOG_BACKUP_COUNT,
                encoding="utf-8",
            )
        )
    except OSError:
        pass
    logging.basicConfig(level=level, format=_FORMAT, handlers=handlers)
