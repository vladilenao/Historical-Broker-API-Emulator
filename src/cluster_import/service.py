"""Фоновый импорт кластерных баров ClusterSource и их догон перед прогоном.

ClusterSource не хранит бары: каждый запрос пересчитывает окно из сделок в одном
тяжёлом слоте, который он делит с UI. Поэтому запросы идут строго по одному,
с паузой, окнами не длиннее лимита таймфрейма, а прогресс сохраняется после
каждого окна — прерванная загрузка продолжается со следующего окна.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from src.cluster_import.client import ClusterSourceClient, ClusterSourceError
from src.cluster_import.mapping import InstrumentMatcher
from src.storage.cluster_bar_repository import (
    TIMEFRAMES,
    WINDOW_LIMITS,
    ClusterBarRepository,
    ClusterContractError,
    PairKey,
    fmt,
    parse_ts,
)

log = logging.getLogger("hbroker.cluster_import")

#: Запас на запись последних сделок бара в ClusterSource (``flush_interval_sec``).
CLOSE_MARGIN = timedelta(seconds=30)
#: Сколько окон первичной загрузки делается за цикл, прежде чем обновить хвосты.
BACKFILL_WINDOWS_PER_CYCLE = 20
#: Синхронизация перед прогоном не ждёт пару, которой осталось больше окон.
SYNC_MAX_WINDOWS = 2
BUSY_MAX_WAIT = 60.0
BUSY_ATTEMPTS = 5

BACKFILLING = "backfilling"
READY = "ready"
BLOCKED = "blocked"
ERROR = "error"


@dataclass(frozen=True)
class ClusterImportSettings:
    url: str
    token: str = field(repr=False)
    instruments: tuple[str, ...]
    timeframes: tuple[str, ...]
    start: datetime
    classifier_version: str
    poll_seconds: float = 300.0
    pause_seconds: float = 2.0
    timeout_seconds: float = 60.0
    refresh_days: float = 7.0

    def __post_init__(self) -> None:
        if not self.instruments:
            raise ValueError("Не заданы инструменты ClusterSource для импорта баров")
        unknown = [tf for tf in self.timeframes if tf not in TIMEFRAMES]
        if unknown or not self.timeframes:
            raise ValueError(
                f"Таймфреймы кластерных баров — из {', '.join(TIMEFRAMES)}; "
                f"неизвестные: {', '.join(unknown) or 'пусто'}"
            )
        if not self.classifier_version:
            raise ValueError("Не задана версия классификатора кластерных баров")

    @property
    def keys(self) -> list[PairKey]:
        return [
            PairKey(instrument, timeframe, self.classifier_version)
            for instrument in self.instruments
            for timeframe in self.timeframes
        ]


@dataclass(frozen=True)
class SourceInstrument:
    """Строка ``GET /api/v1/instruments?kind=all`` ClusterSource, нужная импорту."""

    name: str
    type: str | None
    #: Первый UTC-день с данными (SPEC-0019 G-7); ``None`` — поле не пришло.
    data_from: datetime | None
    #: ``True`` — ClusterSource прислал ``data_from: null``: данных нет вовсе.
    empty: bool
    #: Конец окна хранилища контракта (полночь UTC после ``window.to``).
    window_end: datetime | None


def _day(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    return datetime.fromisoformat(value[:10])


def source_instrument(row: dict[str, Any]) -> SourceInstrument:
    window = row.get("window") if isinstance(row.get("window"), dict) else None
    window_to = _day(window.get("to")) if window else None
    return SourceInstrument(
        name=str(row.get("instrument")),
        type=row.get("type"),
        data_from=_day(row.get("data_from")),
        empty="data_from" in row and row.get("data_from") is None,
        window_end=None if window_to is None else window_to + timedelta(days=1),
    )


def expand_instruments(
    configured: tuple[str, ...], rows: list[dict[str, Any]]
) -> tuple[list[str], dict[str, list[str]], list[str]]:
    """Ключи ClusterSource для импорта (SPEC-0019).

    Непрерывный фьючерс, у актива которого есть хранилища контрактов,
    заменяется ими: бары контрактов несут свой ``uid``, а одновременный импорт
    непрерывного ряда дал бы на один ``uid`` два бара. Актив без хранилищ
    (``contracts: 0``, или ClusterSource до 1.2.0) — непрерывным рядом.
    Возвращает ключи, замены ``непрерывный → контракты`` и неизвестные ключи.
    """
    by_name = {str(row.get("instrument")): row for row in rows if isinstance(row, dict)}
    contracts: dict[str, list[tuple[str, str]]] = {}
    for row in by_name.values():
        underlying = row.get("underlying")
        if row.get("type") == "futures_contract" and underlying:
            window = row.get("window") if isinstance(row.get("window"), dict) else {}
            contracts.setdefault(str(underlying), []).append(
                (str(window.get("from") or ""), str(row.get("instrument")))
            )
    names: list[str] = []
    replaced: dict[str, list[str]] = {}
    unknown: list[str] = []
    for name in configured:
        row = by_name.get(name)
        if row is None:
            unknown.append(name)
            continue
        storages = [key for _, key in sorted(contracts.get(str(row.get("id")), []))]
        if row.get("type") == "continuous_futures" and storages:
            replaced[name] = storages
            names.extend(storages)
        else:
            names.append(name)
    return list(dict.fromkeys(names)), replaced, unknown


def parse_list(value: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in value.split(",") if item.strip())


def parse_start(value: str) -> datetime:
    """Дата или момент начала истории, наивный UTC."""
    moment = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if moment.tzinfo is not None:
        moment = moment.astimezone(UTC).replace(tzinfo=None)
    return moment


def closed_until(now: datetime, timeframe: str) -> datetime:
    """Граница окна, до которой все бары таймфрейма уже закрыты.

    ClusterSource отдаёт бар после ``open_time + tf + flush``. Бары с началом
    раньше этой границы закрыты, поэтому курсор, сдвинутый до неё, ничего не
    пропускает.
    """
    step = TIMEFRAMES[timeframe]
    moment = now - step - CLOSE_MARGIN
    epoch = datetime(1970, 1, 1)
    floored = epoch + step * ((moment - epoch) // step)
    return floored + step


class ClusterImportService:
    def __init__(
        self,
        repository: ClusterBarRepository,
        settings: ClusterImportSettings,
        client: Any | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self.repository = repository
        self.settings = settings
        self.client = client or ClusterSourceClient(
            settings.url, settings.token, timeout=settings.timeout_seconds
        )
        self._clock = clock or (lambda: datetime.now(UTC).replace(tzinfo=None))
        self._stop = threading.Event()
        self._sleep = sleep or (lambda seconds: self._stop.wait(seconds))
        # Окно — единица работы: синхронизация перед прогоном встаёт между окнами
        # фоновой загрузки, а не ждёт её конца.
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._types: dict[str, str | None] = {}
        self._sources: dict[str, SourceInstrument] = {}
        self._keys: list[PairKey] | None = None
        self._replaced: dict[str, list[str]] = {}
        # Блокировка хранится в БД; после перезапуска (поправленных настроек)
        # пара проверяется заново, а не остаётся заблокированной навсегда.
        self._unblock_on_start = True
        self._last_error: str | None = None
        self._requests = 0

    # --- Жизненный цикл -------------------------------------------------------

    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="cluster-import", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(2.0, self.settings.timeout_seconds + 1.0))
            self._thread = None

    def _run(self) -> None:
        while not self._stop.is_set():
            more = False
            try:
                more = self.run_cycle()
            except Exception as exc:  # noqa: BLE001 — рабочий поток не должен умереть
                self._last_error = str(exc)
                log.warning("Импорт кластерных баров не выполнен: %s", exc)
            if not more:
                self._stop.wait(max(1.0, self.settings.poll_seconds))

    # --- Цикл -----------------------------------------------------------------

    def prepare(self) -> list[PairKey]:
        """Список ключей ClusterSource, прогресс пар; возвращает рабочие пары.

        Начало загрузки пары — позже из ``…_FROM`` и ``data_from`` ключа: раньше
        данных у ClusterSource нет, и пустые окна не запрашиваются.
        """
        try:
            items = self.client.instruments()
        except ClusterSourceError as exc:
            self._fail_all(exc)
            raise
        rows = [item for item in items if isinstance(item, dict)]
        self._sources = {
            source.name: source for source in (source_instrument(row) for row in rows)
        }
        self._types = {name: source.type for name, source in self._sources.items()}
        names, self._replaced, unknown = expand_instruments(self.settings.instruments, rows)
        version, timeframes = self.settings.classifier_version, self.settings.timeframes
        keys = [PairKey(name, tf, version) for name in [*names, *unknown] for tf in timeframes]
        active = []
        for key in keys:
            source = self._sources.get(key.cs_instrument)
            if source is not None and source.empty:
                continue  # у ClusterSource нет данных этого ключа
            start = self.settings.start
            if source is not None and source.data_from is not None:
                start = max(start, source.data_from)
            state = self.repository.ensure_state(key, start)
            if self._unblock_on_start and state["state"] == BLOCKED:
                self.repository.set_state(key, BACKFILLING, None)
                state = {**state, "state": BACKFILLING}
            if source is None:
                self.repository.set_state(
                    key, BLOCKED,
                    f"Инструмента {key.cs_instrument} нет в config.yaml ClusterSource",
                )
                continue
            if state["state"] != BLOCKED:
                active.append(key)
        self._keys = [key for key in keys if self.repository.state(key) is not None]
        self._unblock_on_start = False
        return active

    def run_cycle(self) -> bool:
        """Хвосты готовых пар, затем порция первичной загрузки.

        Возвращает ``True``, если первичная загрузка ещё не закончена и следующий
        цикл нужно начать сразу.
        """
        with self._lock:
            keys = self.prepare()
            matcher = self._matcher()
            for key in keys:
                self.repository.remap(key, matcher, self._types.get(key.cs_instrument))
        failed: set[PairKey] = set()
        tailed: set[PairKey] = set()
        for key in keys:
            if self._stop.is_set():
                return False
            if self._windows_left(key) <= 1:
                tailed.add(key)
                if not self._guarded(key, self._tail):
                    failed.add(key)
        keys = [key for key in keys if key not in failed]
        budget = BACKFILL_WINDOWS_PER_CYCLE
        while budget > 0 and not self._stop.is_set():
            pending = [key for key in keys if self._windows_left(key) > 1]
            if not pending:
                break
            for key in pending:
                if budget <= 0 or self._stop.is_set():
                    break
                if not self._guarded(key, self._backfill_step):
                    keys = [item for item in keys if item != key]
                budget -= 1
        # Пара, чья первичная загрузка дошла до последнего окна, сразу догоняет
        # хвост, а не ждёт следующего цикла.
        for key in keys:
            if self._stop.is_set():
                break
            if (key not in tailed and self._windows_left(key) <= 1
                    and not self._guarded(key, self._tail)):
                keys = [item for item in keys if item != key]
        if not self._errors():
            self._last_error = None
        return any(self._windows_left(key) > 1 for key in keys)

    def sync(self) -> dict[str, Any]:
        """Догон хвостов перед прогоном; ошибки ClusterSource не выбрасываются."""
        synchronized = True
        with self._lock:
            try:
                keys = self.prepare()
                matcher = self._matcher()
                for key in keys:
                    self.repository.remap(key, matcher, self._types.get(key.cs_instrument))
            except Exception as exc:  # noqa: BLE001 — сбой ClusterSource не валит sync
                self._last_error = str(exc)
                keys = []
                synchronized = False
            for key in keys:
                if self._windows_left(key) > SYNC_MAX_WINDOWS:
                    synchronized = False
                    continue
                if not self._guarded(key, self._tail, locked=True):
                    synchronized = False
        pairs = self.pairs()
        if any(pair["state"] != READY for pair in pairs):
            synchronized = False
        return {
            "enabled": True,
            "classifier_version": self.settings.classifier_version,
            "synchronized": synchronized,
            "last_error": self._last_error,
            "pairs": pairs,
        }

    # --- Шаги -----------------------------------------------------------------

    def _guarded(self, key: PairKey, step: Callable[[PairKey], None], *,
                 locked: bool = False) -> bool:
        """Шаг пары; сбой записывается в состояние пары. ``False`` — шаг не удался."""
        try:
            if locked:
                step(key)
            else:
                with self._lock:
                    step(key)
        except ClusterSourceError as exc:
            state = _failure_state(exc)
            self.repository.set_state(key, state, str(exc))
            self._last_error = f"{key.cs_instrument} {key.timeframe}: {exc}"
            log.warning("Кластерные бары %s %s: %s", key.cs_instrument, key.timeframe, exc)
            return False
        except ClusterContractError as exc:
            self.repository.set_state(key, BLOCKED, str(exc))
            self._last_error = f"{key.cs_instrument} {key.timeframe}: {exc}"
            log.error("Кластерные бары %s %s заблокированы: %s",
                      key.cs_instrument, key.timeframe, exc)
            return False
        return True

    def _backfill_step(self, key: PairKey) -> None:
        state = self.repository.state(key)
        assert state is not None
        start = parse_ts(state["fetched_through"])
        limit = self._limit(key)
        end = min(start + WINDOW_LIMITS[key.timeframe], limit)
        if start >= end:
            return
        self._fetch(key, start, end, advance=True)
        self._settle(key)

    def _tail(self, key: PairKey) -> None:
        """Новые бары и замена ``preliminary`` за последние ``refresh_days``."""
        state = self.repository.state(key)
        assert state is not None
        now = self._clock()
        limit = self._limit(key)
        fetched = parse_ts(state["fetched_through"])
        floor = now - timedelta(days=self.settings.refresh_days)
        start = fetched
        preliminary = self.repository.first_preliminary(key, floor)
        if preliminary is not None and preliminary < start:
            start = preliminary
        start = max(start, parse_ts(state["start_from"]))
        while start < limit and not self._stop.is_set():
            end = min(start + WINDOW_LIMITS[key.timeframe], limit)
            self._fetch(key, start, end, advance=True)
            start = end
        self._settle(key)

    def _fetch(self, key: PairKey, start: datetime, end: datetime, *, advance: bool) -> None:
        if self._requests:
            self._sleep(self.settings.pause_seconds)
        body = self._request(key, start, end)
        started = time.monotonic()
        result = self.repository.apply_window(
            key, start, end, body, self._matcher(), self._types.get(key.cs_instrument),
            advance_to=end if advance else None, now=self._clock(),
        )
        if result.final_changed:
            log.warning(
                "ClusterSource изменил %d final-бар(ов) %s %s в окне %s — %s",
                result.final_changed, key.cs_instrument, key.timeframe, fmt(start), fmt(end),
            )
        log.info(
            "Кластерные бары %s %s %s — %s: баров %d, новых версий %d, удалено %d (%.2f с)",
            key.cs_instrument, key.timeframe, fmt(start), fmt(end), result.bars,
            result.inserted, result.deleted, time.monotonic() - started,
        )

    def _request(self, key: PairKey, start: datetime, end: datetime) -> dict:
        for attempt in range(1, BUSY_ATTEMPTS + 1):
            self._requests += 1
            try:
                return self.client.bars(key.cs_instrument, key.timeframe, start, end)
            except ClusterSourceError as exc:
                if exc.code != "BUSY" or attempt == BUSY_ATTEMPTS:
                    raise
                wait = min(BUSY_MAX_WAIT, exc.retry_after or 5.0)
                log.info("ClusterSource занят, повтор окна %s %s через %.0f с",
                         key.cs_instrument, key.timeframe, wait)
                self._sleep(wait)
        raise AssertionError("недостижимо")

    def _settle(self, key: PairKey) -> None:
        state = READY if self._windows_left(key) <= 1 else BACKFILLING
        self.repository.set_state(key, state, None)

    # --- Состояние ------------------------------------------------------------

    def _limit(self, key: PairKey) -> datetime:
        """До куда грузить пару: граница закрытых баров, у контракта — конец окна.

        Окно хранилища контракта кончается его последним днём торгов (SPEC-0019):
        истёкший контракт больше не запрашивается каждый цикл.
        """
        limit = closed_until(self._clock(), key.timeframe)
        source = self._sources.get(key.cs_instrument)
        if source is not None and source.window_end is not None:
            limit = min(limit, source.window_end)
        return limit

    def _active_keys(self) -> list[PairKey]:
        return self.settings.keys if self._keys is None else self._keys

    def _matcher(self) -> InstrumentMatcher:
        return InstrumentMatcher(self.repository.instruments())

    def _pair_state(self, key: PairKey) -> str | None:
        state = self.repository.state(key)
        return None if state is None else state["state"]

    def _windows_left(self, key: PairKey) -> int:
        state = self.repository.state(key)
        if state is None:
            return 0
        span = self._limit(key) - parse_ts(state["fetched_through"])
        if span <= timedelta(0):
            return 0
        return math.ceil(span / WINDOW_LIMITS[key.timeframe])

    def _errors(self) -> bool:
        return any(pair["last_error"] for pair in self.pairs())

    def _fail_all(self, exc: ClusterSourceError) -> None:
        self._last_error = str(exc)
        state = _failure_state(exc)
        for key in self._active_keys():
            current = self._pair_state(key)
            if current is not None and current != BLOCKED:
                self.repository.set_state(key, state, str(exc))

    def pairs(self) -> list[dict[str, Any]]:
        result = []
        for key in self._active_keys():
            state = self.repository.state(key)
            if state is None:
                continue
            preliminary = self.repository.first_preliminary(key)
            result.append({
                "instrument": key.cs_instrument,
                "timeframe": key.timeframe,
                "state": state["state"],
                "fetched_through": state["fetched_through"],
                "final_through": (
                    fmt(preliminary) if preliminary is not None else state["fetched_through"]
                ),
                "windows_left": self._windows_left(key),
                "final_changed": int(state["final_changed"]),
                "last_success_at": state["last_success_at"],
                "last_error": state["last_error"],
            })
        return result

    def status(self) -> dict[str, Any]:
        """Состояние без обращения к ClusterSource; ключ не показывается."""
        unmapped = []
        for row in self.repository.unmapped(self.settings.classifier_version):
            hint = None
            if row["reason"] == "no_card" and row["secid"]:
                kind = "share" if self._types.get(row["instrument"]) == "share" else "future"
                hint = f"historical-broker instrument sync --ticker {row['secid']} --type {kind}"
            unmapped.append({**row, "hint": hint})
        matcher = self._matcher()
        mismatches = []
        for row in self.repository.uid_mismatches(self.settings.classifier_version):
            cs_type = self._types.get(row["instrument"])
            # Середина торговой даты МСК: сверка по дате первого расходящегося бара.
            moment = datetime.fromisoformat(row["first_day"]) + timedelta(hours=9)
            by_secid = matcher.by_secid(cs_type, row["secid"], moment)
            card = matcher.card(row["cluster_source_uid"] or "")
            mismatches.append({
                **row,
                "cluster_source_uid_ticker": None if card is None else card.ticker,
                "card_uid_by_secid": by_secid.uid,
                "card_by_secid_reason": by_secid.reason,
            })
        return {
            "enabled": True,
            "url": self.settings.url,
            "classifier_version": self.settings.classifier_version,
            "from": self.settings.start.date().isoformat(),
            "last_error": self._last_error,
            "pairs": self.pairs(),
            "unmapped": unmapped,
            "uid_mismatches": mismatches,
            "replaced_by_contracts": self._replaced,
        }


def _failure_state(exc: ClusterSourceError) -> str:
    """blocked — нужна правка настроек; error — временный сбой."""
    if exc.status in {401, 404, 421} or exc.code in {
        "UNAUTHORIZED", "UNKNOWN_INSTRUMENT", "BAD_PARAMS", "WINDOW_TOO_LARGE", "BAD_HOST",
    }:
        return BLOCKED
    return ERROR
