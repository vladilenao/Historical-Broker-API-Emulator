"""Диагностика зависаний: дамп стеков всех нитей по сигналу SIGUSR1.

Инцидент 12.12.2026: сервер перестал писать логи и отвечать по HTTP, причина
по постфактум-логам не восстановилась. ``kill -USR1 <pid>`` теперь печатает
трейсбеки всех нитей в лог — достаточно один раз снять дамп в момент клина,
чтобы увидеть зациклившийся код.
"""

from __future__ import annotations

import faulthandler
import signal

_ENABLED = False


def setup_faulthandler() -> bool:
    """Включает дамп всех нитей по SIGUSR1; повторные вызовы — no-op.

    Возвращает ``True``, если регистрация прошла (платформа с SIGUSR1).
    """
    global _ENABLED
    if _ENABLED:
        return True
    if not hasattr(signal, "SIGUSR1"):
        return False
    faulthandler.register(signal.SIGUSR1, all_threads=True)
    _ENABLED = True
    return True
