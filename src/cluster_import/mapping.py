"""Сопоставление бара ClusterSource с UID карточки эмулятора.

ClusterSource ключует бар по ``instrument`` и ``secid`` (тикер биржи дня бара),
эмулятор и робот — по UID карточки T-Invest, у фьючерса — по UID контракта.
Тикеры фьючерсов повторяются раз в 10 лет (``SiH6`` — март 2016 и март 2026),
поэтому контракт выбирается по тикеру **и** торговой дате бара. Неоднозначный
случай не решается догадкой: бар остаётся без UID с причиной.

С контракта ClusterSource 1.1.0 (SPEC-0018 G-8) бар может нести ``uid``. Тогда
главный ключ — карточка с этим UID, а ``secid`` + дата — сверка. ClusterSource
хранит соответствие ``secid → uid`` без даты, поэтому для тикера, повторившегося
через 10 лет, его ``uid`` может указывать на другой контракт. Расхождение не
угадывается: бар остаётся без UID с причиной ``uid_mismatch``. Бар без ``uid``
(ответ 1.0.0 или ``null``) сопоставляется по ``secid`` и дате, как раньше.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from src.models import Instrument

NO_CARD = "no_card"
AMBIGUOUS = "ambiguous"
NO_SECID = "no_secid"
UID_MISMATCH = "uid_mismatch"

#: Торговая дата — по МСК (UTC+3 без перехода на летнее время), как у робота.
EXCHANGE_UTC_OFFSET = timedelta(hours=3)
SHARE_TYPES = ("share", "etf")
SHARE_BOARD = "TQBR"


@dataclass(frozen=True)
class Match:
    uid: str | None
    reason: str | None


def trading_date(moment: datetime) -> date:
    return (moment + EXCHANGE_UTC_OFFSET).date()


def _day(value: object) -> date | None:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(UTC).replace(tzinfo=None)
        return trading_date(value)
    if isinstance(value, date):
        return value
    return None


class InstrumentMatcher:
    """Снимок каталога карточек на время одного окна импорта."""

    def __init__(self, instruments: Iterable[Instrument]) -> None:
        self._by_ticker: dict[str, list[Instrument]] = {}
        self._by_uid: dict[str, Instrument] = {}
        for instrument in instruments:
            self._by_ticker.setdefault(instrument.ticker, []).append(instrument)
            self._by_uid[instrument.instrument_id] = instrument

    def match(self, cs_type: str | None, secid: str | None, open_time: datetime,
              uid: str | None = None) -> Match:
        """UID карточки для бара: по ``uid`` ClusterSource, иначе по ``secid`` и дате."""
        found = self.by_secid(cs_type, secid, open_time)
        if uid is None:
            return found
        if found.uid is not None and found.uid != uid:
            return Match(None, UID_MISMATCH)
        card = self._by_uid.get(uid)
        if card is None:
            return Match(None, NO_CARD)
        if secid and card.ticker != secid:
            return Match(None, UID_MISMATCH)
        if card.instrument_type == "future" and not _trades_on(card, trading_date(open_time)):
            return Match(None, UID_MISMATCH)
        return Match(uid, None)

    def by_secid(self, cs_type: str | None, secid: str | None, open_time: datetime) -> Match:
        """Сопоставление только по ``secid`` и торговой дате (без ``uid`` ClusterSource)."""
        if not secid:
            return Match(None, NO_SECID)
        return self._resolve(cs_type, secid, trading_date(open_time))

    def card(self, uid: str) -> Instrument | None:
        return self._by_uid.get(uid)

    def _resolve(self, cs_type: str | None, secid: str, day: date) -> Match:
        cards = self._by_ticker.get(secid, [])
        if cs_type == "share":
            candidates = [card for card in cards if card.instrument_type in SHARE_TYPES]
            main = [card for card in candidates if card.class_code == SHARE_BOARD]
            if len(candidates) > 1 and main:
                candidates = main
        else:
            candidates = [
                card for card in cards
                if card.instrument_type == "future" and _trades_on(card, day)
            ]
        if not candidates:
            return Match(None, NO_CARD)
        if len(candidates) > 1:
            return Match(None, AMBIGUOUS)
        return Match(candidates[0].instrument_id, None)


def _trades_on(card: Instrument, day: date) -> bool:
    """Дата бара внутри обращения контракта; неизвестная граница не ограничивает."""
    first = _day(card.first_trade_date)
    last = _day(card.last_trade_date) or _day(card.expiration_date)
    if first is not None and day < first:
        return False
    return not (last is not None and day > last)
