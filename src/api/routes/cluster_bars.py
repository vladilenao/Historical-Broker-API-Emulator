"""Кластерные бары ClusterSource на снимке — чтение для исторического прогона робота.

UID-маршрут, как ``/api/v1/candles`` и ``/api/v1/trading-schedules``: робот читает
историю по UID контракта и закрепляет её ``snapshot_generation`` из
``POST /api/v1/market-import/sync``. Бары отдаются такими, какими их прислал
ClusterSource (без ``_links``); версии классификатора не смешиваются.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request

from src.api.deps import ApiDeps
from src.api.timeutil import fmt, to_naive_utc
from src.errors import (
    InstrumentNotFoundError,
    InvalidCursorError,
    InvalidIntervalError,
    InvalidPageLimitError,
    InvalidSnapshotError,
    InvalidTimeRangeError,
)
from src.storage.cluster_bar_repository import TIMEFRAMES

router = APIRouter(prefix="/api/v1", tags=["cluster-bars"])

DEFAULT_PAGE_LIMIT = 20_000
MAX_PAGE_LIMIT = 200_000


def _deps(request: Request) -> ApiDeps:
    return request.app.state.deps


def _common(
    deps: ApiDeps,
    instrument_id: str,
    interval: str,
    from_: datetime | None,
    to: datetime | None,
    snapshot_generation: int | None,
) -> tuple[datetime | None, datetime | None, int]:
    if interval not in TIMEFRAMES:
        raise InvalidIntervalError(
            f"Неподдерживаемый таймфрейм кластерных баров '{interval}'. "
            f"Доступные: {', '.join(TIMEFRAMES)}"
        )
    start = to_naive_utc(from_) if from_ is not None else None
    end = to_naive_utc(to) if to is not None else None
    if start is not None and end is not None and start > end:
        raise InvalidTimeRangeError(
            f"from должен быть не позже to (from={fmt(start)}, to={fmt(end)})"
        )
    current = deps.candles.current_generation()
    if snapshot_generation is not None and not 0 <= snapshot_generation <= current:
        # Будущий номер не закрепил бы ответ: в него ещё попадут новые версии.
        raise InvalidSnapshotError(f"snapshot_generation должен быть в пределах 0..{current}")
    if deps.instruments.get(instrument_id) is None:
        raise InstrumentNotFoundError(instrument_id=instrument_id)
    return start, end, current if snapshot_generation is None else snapshot_generation


_UID = Query(min_length=1, description="UID карточки эмулятора; у фьючерса — UID контракта.")
_INTERVAL = Query(description="Таймфрейм бара: 1m, 5m, 15m, 1h.")
_VERSION = Query(min_length=1, description="Версия классификатора ClusterSource, например bars-v1.")
_FROM = Query(alias="from", description="Начало по open_time включительно, UTC.")
_TO = Query(description="Конец по open_time включительно, UTC.")
_SNAPSHOT = Query(description="Номер снимка из POST /api/v1/market-import/sync.")


@router.get(
    "/cluster-bars",
    summary="Кластерные бары инструмента на снимке",
    description=(
        "Бары ClusterSource (SPEC-0017), сопоставленные UID, видимые в снимке, по "
        "возрастанию open_time. Каждый бар — ClusterBar без _links. Постранично: "
        "next_cursor передаётся как cursor."
    ),
)
def get_cluster_bars(
    instrument_id: Annotated[str, _UID],
    interval: Annotated[str, _INTERVAL],
    classifier_version: Annotated[str, _VERSION],
    from_: Annotated[datetime | None, _FROM] = None,
    to: Annotated[datetime | None, _TO] = None,
    snapshot_generation: Annotated[int | None, _SNAPSHOT] = None,
    limit: Annotated[int, Query(description="Потолок баров в ответе.")] = DEFAULT_PAGE_LIMIT,
    cursor: Annotated[str | None, Query(description="next_cursor предыдущей страницы.")] = None,
    deps: Annotated[ApiDeps, Depends(_deps)] = None,
) -> dict[str, Any]:
    if limit < 1 or limit > MAX_PAGE_LIMIT:
        raise InvalidPageLimitError(f"limit должен быть от 1 до {MAX_PAGE_LIMIT}, получено {limit}")
    start, end, generation = _common(deps, instrument_id, interval, from_, to,
                                     snapshot_generation)
    after = None
    if cursor is not None:
        try:
            after = to_naive_utc(datetime.fromisoformat(cursor.replace("Z", "+00:00")))
        except ValueError as exc:
            raise InvalidCursorError("cursor — значение next_cursor предыдущей страницы") from exc
    repository = deps.cluster_bars
    bars: list[dict[str, Any]] = []
    classifier = None
    if repository is not None:
        bars = repository.bars(instrument_id, interval, classifier_version, generation,
                               start=start, end=end, after=after, limit=limit + 1)
        classifier = repository.classifier(instrument_id, classifier_version, generation)
    next_cursor = None
    if len(bars) > limit:
        bars = bars[:limit]
        next_cursor = fmt(datetime.fromisoformat(bars[-1]["open_time"].replace("Z", "+00:00")))
    return {
        "instrument_id": instrument_id,
        "interval": interval,
        "classifier_version": classifier_version,
        "classifier": classifier,
        "from": fmt(start) if start is not None else None,
        "to": fmt(end) if end is not None else None,
        "snapshot_generation": generation,
        "count": len(bars),
        "next_cursor": next_cursor,
        "bars": bars,
    }


@router.get(
    "/cluster-bars/coverage",
    summary="Покрытие кластерными барами на снимке",
    description=(
        "Окна импорта, видимые в снимке, границы и число баров, final_through и счётчики "
        "качества — для предпроверки прогона."
    ),
)
def get_cluster_bars_coverage(
    instrument_id: Annotated[str, _UID],
    interval: Annotated[str, _INTERVAL],
    classifier_version: Annotated[str, _VERSION],
    from_: Annotated[datetime | None, _FROM] = None,
    to: Annotated[datetime | None, _TO] = None,
    snapshot_generation: Annotated[int | None, _SNAPSHOT] = None,
    deps: Annotated[ApiDeps, Depends(_deps)] = None,
) -> dict[str, Any]:
    start, end, generation = _common(deps, instrument_id, interval, from_, to,
                                     snapshot_generation)
    if deps.cluster_bars is None:
        coverage: dict[str, Any] = {
            "cs_instruments": [], "imported": [], "first_bar": None, "last_bar": None,
            "count": 0, "final_through": None, "preliminary": 0, "quality_not_ok": 0,
            "labels_none": 0, "trading_days": 0,
        }
    else:
        coverage = deps.cluster_bars.coverage(
            instrument_id, interval, classifier_version, generation, start, end
        )
    return {
        "instrument_id": instrument_id,
        "interval": interval,
        "classifier_version": classifier_version,
        "snapshot_generation": generation,
        **coverage,
    }


@router.get(
    "/cluster-import/status",
    summary="Состояние импорта кластерных баров",
    description="Пары, прогресс, ошибки и secid без UID. К ClusterSource не обращается.",
)
def get_cluster_import_status(deps: Annotated[ApiDeps, Depends(_deps)]) -> dict[str, Any]:
    if deps.cluster_import is None:
        return {"enabled": False}
    return deps.cluster_import.status()
