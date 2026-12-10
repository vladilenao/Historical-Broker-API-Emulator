"""Кластерные бары ClusterSource в эмуляторе: импорт, снимок, чтение, готовность.

ClusterSource в тестах — заглушка: сетевых вызовов нет. Проект —
docs/cluster-bars-import-design.md.
"""

from __future__ import annotations

import copy
import json
from datetime import datetime, timedelta
from io import BytesIO
from urllib.error import HTTPError

import pytest
from fastapi.testclient import TestClient
from src.api.app import create_app
from src.api.deps import ApiDeps
from src.cluster_import.client import ClusterSourceClient, ClusterSourceError
from src.cluster_import.mapping import (
    AMBIGUOUS,
    NO_CARD,
    NO_SECID,
    UID_MISMATCH,
    InstrumentMatcher,
)
from src.cluster_import.service import (
    BACKFILLING,
    BLOCKED,
    READY,
    ClusterImportService,
    ClusterImportSettings,
    closed_until,
)
from src.history.readiness import WARNING, check_readiness
from src.market_import.service import ImportSettings, MarketImportService
from src.models import Instrument
from src.storage.candle_repository import CandleRepository
from src.storage.cluster_bar_repository import (
    WINDOW_LIMITS,
    ClusterBarRepository,
    PairKey,
)
from src.storage.database import DatabaseError, connect, initialize, reset_database
from src.storage.import_repository import ImportRepository
from src.storage.instrument_repository import InstrumentRepository
from tests.unit.test_market_import import FakeExport, candle_change
from tests.unit.test_readiness import RULES, _db, _gold_chain

VERSION = "bars-v1"
CLASSIFIER = {
    "version": VERSION,
    "level_step_ticks": 1,
    "min_body_levels": 1,
    "super_min_gap_levels": 1,
    "poc_tie": "nearest_to_body",
}
NOW = datetime(2026, 1, 20, 12, 0)


def iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%S.000000Z")


_NO_UID = object()


def bar(instrument: str, secid: str | None, open_time: datetime, *, timeframe: str = "5m",
        label: str = "DU1", revision: str = "final", quality: str = "ok",
        close: float = 101.0, version: str = VERSION, uid: object = _NO_UID) -> dict:
    """Бар контракта 1.0.0 (без ``uid``); ``uid=`` — бар контракта 1.1.0."""
    strong = label != "NONE"
    extra = {} if uid is _NO_UID else {"uid": uid}
    return extra | {
        "instrument": instrument,
        "secid": secid,
        "timeframe": timeframe,
        "open_time": iso(open_time),
        "revision": revision,
        "quality": quality,
        "quality_reasons": [] if quality == "ok" else ["stream_gap"],
        "classifier_version": version,
        "open": 100.0, "high": 102.0, "low": 99.0, "close": close,
        "volume": 1000, "delta": 120,
        "level_step": 0.01,
        "poc_price": 99.5, "poc_body_pos": -0.5, "poc_bar_pos": 0.1667,
        "label": label,
        "kind": label[0] if strong else None,
        "direction": label[1] if strong else None,
        "grade": int(label[2]) if strong else None,
        "none_reason": None if strong else "doji",
        "gap_levels": 3 if strong and label.endswith("1") else None,
        "super": strong and label.endswith("1"),
        "delta_effect": "strengthens" if strong else None,
        "delta_peak_pos": 0.8,
        "_links": {"footprint": {"href": "/api/v1/footprint?instrument=x"}},
    }


def parse(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=None)


class FakeClusterSource:
    """Заглушка ``GET /api/v1/instruments`` и ``GET /api/v1/bars`` ClusterSource."""

    def __init__(self, types: dict[str, str]) -> None:
        self.types = types
        self.store: dict[tuple[str, str], dict[datetime, dict]] = {}
        self.calls: list[tuple[str, str, datetime, datetime]] = []
        self.errors: list[Exception | None] = []
        self.version = VERSION
        self.classifier = dict(CLASSIFIER)
        self.down = False
        #: Строки ``/instruments?kind=all`` ClusterSource 1.2.0; ``None`` — список
        #: ``config.yaml`` ClusterSource до 1.2.0 (только ключ и тип).
        self.rows: list[dict] | None = None

    def put(self, *bars: dict) -> None:
        for item in bars:
            key = (item["instrument"], item["timeframe"])
            self.store.setdefault(key, {})[parse(item["open_time"])] = item

    def remove(self, instrument: str, timeframe: str, open_time: datetime) -> None:
        del self.store[(instrument, timeframe)][open_time]

    def instruments(self, kind: str = "all") -> list[dict]:
        assert kind == "all"
        if self.down:
            raise ClusterSourceError("ClusterSource недоступен: connection refused")
        if self.rows is not None:
            return copy.deepcopy(self.rows)
        return [{"instrument": name, "type": kind} for name, kind in self.types.items()]

    def bars(self, instrument: str, timeframe: str, start: datetime, end: datetime) -> dict:
        self.calls.append((instrument, timeframe, start, end))
        assert end - start <= WINDOW_LIMITS[timeframe], "окно больше лимита ClusterSource"
        if self.down:
            raise ClusterSourceError("ClusterSource недоступен: connection refused")
        if self.errors:
            error = self.errors.pop(0)
            if error is not None:
                raise error
        rows = sorted(
            (moment, item)
            for moment, item in self.store.get((instrument, timeframe), {}).items()
            if start <= moment < end
        )
        return {
            "instrument": instrument,
            "tf": timeframe,
            "window": {"from": iso(start), "to": iso(end)},
            "classifier": {**self.classifier, "version": self.version},
            "bars": [copy.deepcopy(item) for _, item in rows],
            "_links": {},
        }


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def _share(uid="uid-sber", ticker="SBER", class_code="TQBR") -> Instrument:
    return Instrument(instrument_id=uid, ticker=ticker, instrument_type="share",
                      class_code=class_code, lot=10, min_price_increment=0.01)


def _contract(uid: str, ticker: str, first: str, expiration: str) -> Instrument:
    expires = datetime.fromisoformat(expiration)
    return Instrument(
        instrument_id=uid, ticker=ticker, instrument_type="future", class_code="SPBFUT",
        name=f"{ticker} контракт", first_trade_date=datetime.fromisoformat(first),
        expiration_date=expires, last_trade_date=expires - timedelta(hours=8),
    )


def _setup(tmp_path, instruments=None):
    path = tmp_path / "historical.db"
    conn = connect(path)
    initialize(conn, path)
    InstrumentRepository(conn).upsert_many([_share()] if instruments is None else instruments)
    return path, conn


def _service(path, fake, *, instruments=("SBER",), timeframes=("5m",),
             start=datetime(2026, 1, 1), version=VERSION, clock=None, sleeps=None):
    settings = ClusterImportSettings(
        url="http://127.0.0.1:8103", token="cs-secret", instruments=instruments,
        timeframes=timeframes, start=start, classifier_version=version,
        pause_seconds=2.0,
    )
    waits = sleeps if sleeps is not None else []
    return ClusterImportService(
        ClusterBarRepository(path), settings, client=fake,
        clock=clock or Clock(NOW), sleep=waits.append,
    )


def _app(conn, path, service=None, market_import=None):
    return create_app(ApiDeps(
        candles=CandleRepository(conn), instruments=InstrumentRepository(conn),
        cluster_bars=ClusterBarRepository(path), cluster_import=service,
        market_import=market_import,
    ))


def _read(client, *, uid="uid-sber", generation=None, **params):
    query = {"instrument_id": uid, "interval": "5m", "classifier_version": VERSION, **params}
    if generation is not None:
        query["snapshot_generation"] = generation
    response = client.get("/api/v1/cluster-bars", params=query)
    assert response.status_code == 200, response.text
    return response.json()


# --- Импорт: окна, темп, возобновление -----------------------------------------


def test_backfill_goes_by_window_limit_with_pause_and_resumes(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.put(*(bar("SBER", "SBER", datetime(2026, 1, day, 7)) for day in range(2, 20)))
    sleeps: list[float] = []
    fake.errors = [None, ClusterSourceError("ClusterSource недоступен: timeout")]
    service = _service(path, fake, sleeps=sleeps)

    service.run_cycle()
    key = PairKey("SBER", "5m", VERSION)
    state = service.repository.state(key)
    # Первое окно применено, второе упало: курсор — на конце первого.
    assert state["fetched_through"] == "2026-01-08 00:00:00"
    assert state["state"] == "error"
    assert fake.calls[0][2:] == (datetime(2026, 1, 1), datetime(2026, 1, 8))

    fake.calls.clear()
    service.run_cycle()
    # Возобновление со следующего окна, окна идут встык и не длиннее 7 дней.
    assert fake.calls[0][2] == datetime(2026, 1, 8)
    for (_, _, _, end), (_, _, start, _) in zip(fake.calls, fake.calls[1:], strict=False):
        assert end == start
    assert fake.calls[-1][3] == closed_until(NOW, "5m")
    assert service.repository.state(key)["state"] == READY
    assert sleeps and set(sleeps) == {2.0}

    with TestClient(_app(conn, path, service)) as client:
        body = _read(client)
    assert body["count"] == 18
    assert "_links" not in body["bars"][0]
    assert body["classifier"] == CLASSIFIER
    conn.close()


def test_closed_until_skips_bar_that_is_still_open():
    # 10:04:30 — бар 10:00 ещё идёт; граница не должна его пропустить.
    assert closed_until(datetime(2026, 1, 1, 10, 4, 30), "5m") == datetime(2026, 1, 1, 10, 0)
    assert closed_until(datetime(2026, 1, 1, 10, 5, 29), "5m") == datetime(2026, 1, 1, 10, 0)
    # Бар 10:00 закрыт и записан ClusterSource — граница сдвигается за него.
    assert closed_until(datetime(2026, 1, 1, 10, 5, 31), "5m") == datetime(2026, 1, 1, 10, 5)
    assert closed_until(datetime(2026, 1, 1, 11, 0, 31), "1h") == datetime(2026, 1, 1, 11, 0)


def test_busy_waits_retry_after_and_repeats_same_window(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.put(bar("SBER", "SBER", datetime(2026, 1, 19, 7)))
    fake.errors = [ClusterSourceError("занят", 503, "BUSY", retry_after=3)]
    sleeps: list[float] = []
    service = _service(path, fake, start=datetime(2026, 1, 18), sleeps=sleeps)
    service.run_cycle()
    assert 3 in sleeps
    assert fake.calls[0] == fake.calls[1]
    assert service.repository.state(PairKey("SBER", "5m", VERSION))["state"] == READY
    conn.close()


@pytest.mark.parametrize(
    ("error", "state"),
    [
        (ClusterSourceError("ключ", 401, "UNAUTHORIZED"), BLOCKED),
        (ClusterSourceError("tf", 400, "BAD_PARAMS"), BLOCKED),
        (ClusterSourceError("сеть"), "error"),
    ],
)
def test_failures_block_or_retry(tmp_path, error, state):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.errors = [error]
    service = _service(path, fake, start=datetime(2026, 1, 18))
    service.run_cycle()
    current = service.repository.state(PairKey("SBER", "5m", VERSION))
    assert current["state"] == state
    assert current["fetched_through"] == "2026-01-18 00:00:00"
    conn.close()


def test_unknown_instrument_is_blocked_without_requests(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"GAZP": "share"})
    service = _service(path, fake)
    service.run_cycle()
    state = service.repository.state(PairKey("SBER", "5m", VERSION))
    assert state["state"] == BLOCKED
    assert "SBER" in state["last_error"]
    assert fake.calls == []
    conn.close()


# --- Снимок и версии -----------------------------------------------------------


def test_snapshot_pins_preliminary_and_tail_replaces_it_with_final(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    moment = datetime(2026, 1, 19, 7)
    fake.put(bar("SBER", "SBER", moment, revision="preliminary", label="NONE",
                 quality="degraded", close=100.5))
    clock = Clock(NOW)
    service = _service(path, fake, start=datetime(2026, 1, 18), clock=clock)
    service.run_cycle()
    with TestClient(_app(conn, path, service)) as client:
        old = client.get("/api/v1/cluster-bars", params={
            "instrument_id": "uid-sber", "interval": "5m", "classifier_version": VERSION,
        }).json()["snapshot_generation"]

        # Повтор без изменений ничего не пишет и не тратит поколения.
        clock.now = NOW + timedelta(seconds=1)
        service.run_cycle()
        assert CandleRepository(conn).current_generation() == old

        fake.put(bar("SBER", "SBER", moment, revision="final", label="DU1", close=101.0))
        clock.now = NOW + timedelta(minutes=10)
        service.run_cycle()

        before = _read(client, generation=old)["bars"]
        after = _read(client)["bars"]
    assert [(item["revision"], item["label"]) for item in before] == [("preliminary", "NONE")]
    assert [(item["revision"], item["label"]) for item in after] == [("final", "DU1")]
    conn.close()


def test_bar_missing_from_source_is_hidden_by_deletion_version(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    first, second = datetime(2026, 1, 19, 7), datetime(2026, 1, 19, 7, 5)
    fake.put(bar("SBER", "SBER", first, revision="preliminary"),
             bar("SBER", "SBER", second, revision="preliminary"))
    clock = Clock(NOW)
    service = _service(path, fake, start=datetime(2026, 1, 18), clock=clock)
    service.run_cycle()
    snapshot = CandleRepository(conn).current_generation()
    fake.remove("SBER", "5m", second)
    clock.now = NOW + timedelta(minutes=10)
    service.run_cycle()
    with TestClient(_app(conn, path, service)) as client:
        assert _read(client, generation=snapshot)["count"] == 2
        assert [item["open_time"] for item in _read(client)["bars"]] == [iso(first)]
    conn.close()


def test_changed_final_bar_is_counted(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    moment = datetime(2026, 1, 19, 7)
    # Final-бар позже preliminary попадает в повторный запрос хвоста.
    fake.put(bar("SBER", "SBER", moment, revision="preliminary"),
             bar("SBER", "SBER", moment + timedelta(hours=1), revision="final"))
    clock = Clock(NOW)
    service = _service(path, fake, start=datetime(2026, 1, 18), clock=clock)
    service.run_cycle()
    fake.put(bar("SBER", "SBER", moment + timedelta(hours=1), revision="final", close=99.0))
    clock.now = NOW + timedelta(minutes=10)
    service.run_cycle()
    assert service.pairs()[0]["final_changed"] == 1
    conn.close()


def test_other_classifier_version_blocks_pair_and_writes_nothing(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.version = "bars-v2"
    fake.put(bar("SBER", "SBER", datetime(2026, 1, 19, 7), version="bars-v2"))
    service = _service(path, fake, start=datetime(2026, 1, 18))
    service.run_cycle()
    state = service.repository.state(PairKey("SBER", "5m", VERSION))
    assert state["state"] == BLOCKED
    assert "bars-v2" in state["last_error"]
    assert conn.execute("SELECT COUNT(*) FROM cluster_bar_versions").fetchone()[0] == 0
    conn.close()


def test_changed_classifier_params_under_same_version_block_pair(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.put(bar("SBER", "SBER", datetime(2026, 1, 19, 7)))
    clock = Clock(NOW)
    service = _service(path, fake, start=datetime(2026, 1, 18), clock=clock)
    service.run_cycle()
    fake.classifier["level_step_ticks"] = 5
    clock.now = NOW + timedelta(days=1)
    service.run_cycle()
    state = service.repository.state(PairKey("SBER", "5m", VERSION))
    assert state["state"] == BLOCKED
    assert "параметры классификатора" in state["last_error"]
    conn.close()


def test_classifier_versions_are_stored_and_read_apart(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    moment = datetime(2026, 1, 19, 7)
    fake.put(bar("SBER", "SBER", moment, label="DU1"))
    _service(path, fake, start=datetime(2026, 1, 18)).run_cycle()
    fake.version = "bars-v2"
    fake.put(bar("SBER", "SBER", moment, label="SU2", version="bars-v2"))
    _service(path, fake, start=datetime(2026, 1, 18), version="bars-v2").run_cycle()
    with TestClient(_app(conn, path)) as client:
        v1 = _read(client, classifier_version=VERSION)
        v2 = _read(client, classifier_version="bars-v2")
    assert [item["label"] for item in v1["bars"]] == ["DU1"]
    assert [item["label"] for item in v2["bars"]] == ["SU2"]
    assert v2["classifier"]["version"] == "bars-v2"
    conn.close()


# --- Сопоставление --------------------------------------------------------------


def test_futures_ticker_repeating_every_ten_years_is_matched_by_date():
    old = _contract("uid-sih6-2016", "SiH6", "2015-03-16 07:00:00", "2016-03-17 15:00:00")
    new = _contract("uid-sih6-2026", "SiH6", "2025-03-17 07:00:00", "2026-03-19 15:00:00")
    matcher = InstrumentMatcher([old, new])
    assert matcher.match("continuous_futures", "SiH6", datetime(2026, 1, 12, 7)).uid == (
        "uid-sih6-2026"
    )
    assert matcher.match("continuous_futures", "SiH6", datetime(2016, 1, 12, 7)).uid == (
        "uid-sih6-2016"
    )
    assert matcher.match("continuous_futures", "SiH6", datetime(2020, 1, 12, 7)).reason == NO_CARD
    assert matcher.match("continuous_futures", None, datetime(2026, 1, 12, 7)).reason == NO_SECID


def test_share_prefers_main_board_and_refuses_to_guess():
    matcher = InstrumentMatcher([_share("uid-tqbr"), _share("uid-spb", class_code="SPBXM")])
    assert matcher.match("share", "SBER", datetime(2026, 1, 12, 7)).uid == "uid-tqbr"
    twins = InstrumentMatcher([_share("uid-a", class_code="X"), _share("uid-b", class_code="Y")])
    assert twins.match("share", "SBER", datetime(2026, 1, 12, 7)).reason == AMBIGUOUS


def test_cluster_source_uid_is_the_primary_key_and_secid_date_is_the_check():
    old = _contract("uid-sih6-2016", "SiH6", "2015-03-16 07:00:00", "2016-03-17 15:00:00")
    new = _contract("uid-sih6-2026", "SiH6", "2025-03-17 07:00:00", "2026-03-19 15:00:00")
    matcher = InstrumentMatcher([old, new, _share("uid-a", class_code="X"),
                                 _share("uid-b", class_code="Y")])
    bar_2026 = datetime(2026, 1, 12, 7)
    futures = "continuous_futures"
    # uid совпадает со сверкой по secid и дате.
    assert matcher.match(futures, "SiH6", bar_2026, "uid-sih6-2026").uid == "uid-sih6-2026"
    # uid снимает неоднозначность, которую secid не решает.
    assert matcher.match("share", "SBER", bar_2026, "uid-b").uid == "uid-b"
    # ClusterSource хранит secid → uid без даты: uid нового контракта на баре 2016 года.
    stale = matcher.match(futures, "SiH6", datetime(2016, 1, 12, 7), "uid-sih6-2026")
    assert (stale.uid, stale.reason) == (None, UID_MISMATCH)
    # Карточка с uid ClusterSource — другой тикер.
    other = matcher.match(futures, "SiM6", bar_2026, "uid-sih6-2026")
    assert (other.uid, other.reason) == (None, UID_MISMATCH)
    # Карточки с таким uid нет — бар ждёт её, как и без uid.
    assert matcher.match(futures, "SiH6", datetime(2020, 1, 12, 7), "uid-x").reason == NO_CARD
    # uid null или нет поля (ответ 1.0.0) — запасной путь по secid и дате.
    assert matcher.match(futures, "SiH6", bar_2026, None).uid == "uid-sih6-2026"


def test_uid_mismatch_is_hidden_and_shown_in_status(tmp_path):
    cards = (
        _contract("uid-sih6-2016", "SiH6", "2015-03-16 07:00:00", "2016-03-17 15:00:00"),
        _contract("uid-sih6-2026", "SiH6", "2025-03-17 07:00:00", "2026-03-19 15:00:00"),
    )
    path, conn = _setup(tmp_path, instruments=list(cards))
    fake = FakeClusterSource({"Si_CONTINUOUS": "continuous_futures"})
    good, bad = datetime(2026, 1, 19, 7), datetime(2026, 1, 19, 7, 5)
    fake.put(bar("Si_CONTINUOUS", "SiH6", good, uid="uid-sih6-2026"),
             bar("Si_CONTINUOUS", "SiH6", bad, uid="uid-sih6-2016"))
    service = _service(path, fake, instruments=("Si_CONTINUOUS",),
                       start=datetime(2026, 1, 18))
    service.run_cycle()
    with TestClient(_app(conn, path, service)) as client:
        visible = _read(client, uid="uid-sih6-2026")
        assert [item["open_time"] for item in visible["bars"]] == [iso(good)]
        assert visible["bars"][0]["uid"] == "uid-sih6-2026"
        assert _read(client, uid="uid-sih6-2016")["count"] == 0
        status = client.get("/api/v1/cluster-import/status").json()
    assert [row["reason"] for row in status["unmapped"]] == [UID_MISMATCH]
    assert status["uid_mismatches"] == [{
        "instrument": "Si_CONTINUOUS", "secid": "SiH6",
        "cluster_source_uid": "uid-sih6-2016", "cluster_source_uid_ticker": "SiH6",
        "card_uid_by_secid": "uid-sih6-2026", "card_by_secid_reason": None,
        "first_day": "2026-01-19", "last_day": "2026-01-19", "bars": 1,
    }]
    conn.close()


def test_bar_without_card_waits_and_late_card_does_not_change_old_snapshot(tmp_path):
    path, conn = _setup(tmp_path, instruments=())
    fake = FakeClusterSource({"Si_CONTINUOUS": "continuous_futures"})
    fake.put(bar("Si_CONTINUOUS", "SiH6", datetime(2026, 1, 19, 7)))
    clock = Clock(NOW)
    service = _service(path, fake, instruments=("Si_CONTINUOUS",), start=datetime(2026, 1, 18),
                       clock=clock)
    service.run_cycle()
    status = service.status()
    assert status["unmapped"][0]["secid"] == "SiH6"
    assert status["unmapped"][0]["reason"] == NO_CARD
    assert "instrument sync --ticker SiH6 --type future" in status["unmapped"][0]["hint"]
    before = CandleRepository(conn).current_generation()

    InstrumentRepository(conn).upsert(
        _contract("uid-sih6", "SiH6", "2025-03-17 07:00:00", "2026-03-19 15:00:00")
    )
    clock.now = NOW + timedelta(minutes=10)
    service.run_cycle()
    assert service.status()["unmapped"] == []
    with TestClient(_app(conn, path, service)) as client:
        assert _read(client, uid="uid-sih6", generation=before)["count"] == 0
        current = _read(client, uid="uid-sih6")
    assert [item["secid"] for item in current["bars"]] == ["SiH6"]
    conn.close()


# --- Синхронизация перед прогоном ------------------------------------------------


def _market(path, service):
    return MarketImportService(
        ImportRepository(path), ImportSettings(url="http://127.0.0.1:8101", token="secret"),
        client=FakeExport([candle_change(1, 1, "101.50")]), cluster_import=service,
    )


def test_sync_pins_cluster_bars_in_snapshot_generation(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.put(bar("SBER", "SBER", datetime(2026, 1, 19, 7)))
    clock = Clock(NOW)
    service = _service(path, fake, start=datetime(2026, 1, 18), clock=clock)
    service.run_cycle()
    fake.put(bar("SBER", "SBER", datetime(2026, 1, 20, 12)))
    clock.now = NOW + timedelta(minutes=10)
    with TestClient(_app(conn, path, service, _market(path, service))) as client:
        sync = client.post("/api/v1/market-import/sync").json()
        assert sync["cluster_bars"]["synchronized"] is True
        assert sync["cluster_bars"]["pairs"][0]["state"] == READY
        # Новый бар догнан до выдачи номера и виден в этом снимке.
        pinned = _read(client, generation=sync["snapshot_generation"])
        assert pinned["count"] == 2
    conn.close()


def test_sync_survives_unavailable_cluster_source(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.down = True
    service = _service(path, fake, start=datetime(2026, 1, 18))
    with TestClient(_app(conn, path, service, _market(path, service))) as client:
        response = client.post("/api/v1/market-import/sync")
    assert response.status_code == 200
    body = response.json()
    assert body["synchronized"] is True
    assert body["cluster_bars"]["synchronized"] is False
    assert "недоступен" in body["cluster_bars"]["last_error"]
    conn.close()


def test_sync_does_not_wait_for_backfill(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    service = _service(path, fake, start=datetime(2024, 1, 1))
    result = service.sync()
    assert result["synchronized"] is False
    assert result["pairs"][0]["state"] == BACKFILLING
    assert result["pairs"][0]["windows_left"] > 100
    assert fake.calls == []
    conn.close()


def test_sync_without_cluster_import_reports_disabled(tmp_path):
    path, conn = _setup(tmp_path)
    with TestClient(_app(conn, path, None, _market(path, None))) as client:
        assert client.post("/api/v1/market-import/sync").json()["cluster_bars"] == {
            "enabled": False
        }
        assert client.get("/api/v1/cluster-import/status").json() == {"enabled": False}
    conn.close()


# --- Чтение ---------------------------------------------------------------------


def test_read_pages_coverage_and_errors(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    times = [datetime(2026, 1, 19, 7) + timedelta(minutes=5 * step) for step in range(5)]
    fake.put(*(bar("SBER", "SBER", moment) for moment in times[:3]))
    fake.put(bar("SBER", "SBER", times[3], revision="preliminary", label="NONE",
                 quality="degraded"))
    fake.put(bar("SBER", "SBER", times[4], revision="preliminary"))
    service = _service(path, fake, start=datetime(2026, 1, 18))
    service.run_cycle()
    with TestClient(_app(conn, path, service)) as client:
        first = _read(client, limit=2)
        assert first["count"] == 2 and first["next_cursor"] == "2026-01-19 07:05:00"
        rest = _read(client, limit=10, cursor=first["next_cursor"])
        assert [item["open_time"] for item in rest["bars"]] == [iso(item) for item in times[2:]]
        assert rest["next_cursor"] is None
        window = _read(client, **{"from": "2026-01-19T07:05:00", "to": "2026-01-19T07:10:00"})
        assert window["count"] == 2

        coverage = client.get("/api/v1/cluster-bars/coverage", params={
            "instrument_id": "uid-sber", "interval": "5m", "classifier_version": VERSION,
        }).json()
        assert coverage["cs_instruments"] == ["SBER"]
        assert coverage["imported"] == [
            {"from": "2026-01-18 00:00:00", "to": "2026-01-20 11:55:00"}
        ]
        assert coverage["count"] == 5
        assert coverage["first_bar"] == "2026-01-19 07:00:00"
        assert coverage["final_through"] == "2026-01-19 07:15:00"
        assert (coverage["preliminary"], coverage["quality_not_ok"],
                coverage["labels_none"], coverage["trading_days"]) == (2, 1, 1, 1)

        params = {"instrument_id": "uid-sber", "classifier_version": VERSION}
        bad = client.get("/api/v1/cluster-bars", params={**params, "interval": "30m"})
        assert bad.status_code == 400 and bad.json()["error"]["code"] == "INVALID_INTERVAL"
        unknown = client.get("/api/v1/cluster-bars", params={
            **params, "interval": "5m", "instrument_id": "uid-x"})
        assert unknown.status_code == 404
        future = client.get("/api/v1/cluster-bars", params={
            **params, "interval": "5m", "snapshot_generation": 10**6})
        assert future.json()["error"]["code"] == "INVALID_SNAPSHOT"
        missing = client.get("/api/v1/cluster-bars", params={
            "instrument_id": "uid-sber", "interval": "5m"})
        assert missing.status_code == 400

        status = client.get("/api/v1/cluster-import/status")
        assert status.json()["pairs"][0]["state"] == READY
        assert "cs-secret" not in status.text
    conn.close()


def test_openapi_describes_cluster_bar_operations(tmp_path):
    path, conn = _setup(tmp_path)
    with TestClient(_app(conn, path)) as client:
        spec = client.get("/openapi.json").json()
    for route in ("/api/v1/cluster-bars", "/api/v1/cluster-bars/coverage",
                  "/api/v1/cluster-import/status"):
        assert spec["paths"][route]["get"]["x-status"] == "implemented"
    schema = spec["components"]["schemas"]["ClusterBar"]
    # uid (ClusterSource 1.1.0) необязателен: ответы 1.0.0 без него валидны.
    assert set(schema["required"]) == set(bar("SBER", "SBER", NOW)) - {"_links"}
    assert set(schema["properties"]) == set(bar("SBER", "SBER", NOW, uid="u")) - {"_links"}
    conn.close()


# --- Готовность и хранение -------------------------------------------------------


def test_verify_warns_about_contract_days_without_bars(tmp_path):
    readiness_now = datetime(2026, 10, 12, 12, 0)
    conn = _db(tmp_path, _gold_chain())
    path = tmp_path / "readiness.db"
    fake = FakeClusterSource({"GOLD_CONTINUOUS": "continuous_futures"})
    day = datetime(2026, 9, 1, 7)
    while day < datetime(2026, 10, 12):
        # ClusterSource держит GD-Z6 по 7 октября включительно, затем — паузу ролла.
        if day.date() <= datetime(2026, 10, 7).date():
            fake.put(bar("GOLD_CONTINUOUS", "GD-Z6", day))
        elif day.date() >= datetime(2026, 10, 9).date():
            fake.put(bar("GOLD_CONTINUOUS", "GD-H7", day))
        day += timedelta(days=1)
    service = _service(path, fake, instruments=("GOLD_CONTINUOUS",),
                       start=datetime(2026, 8, 1), clock=Clock(readiness_now))
    while service.run_cycle():
        pass
    report = check_readiness(conn, now=readiness_now, rules=[RULES],
                             cluster_classifier_version=VERSION)
    issues = [issue for issue in report.families[0].issues
              if issue.code.startswith("CLUSTER_BARS")]
    assert [(issue.code, issue.contract) for issue in issues] == [
        ("CLUSTER_BARS_DAYS_MISSING", "GOLD-3.27")
    ]
    assert issues[0].severity == WARNING
    assert "2026-10-07 — 2026-10-08" in issues[0].message
    # Без версии классификатора кластерные бары не проверяются.
    plain = check_readiness(conn, now=readiness_now, rules=[RULES])
    assert not any(issue.code.startswith("CLUSTER_BARS")
                   for family in plain.families for issue in family.issues)
    conn.close()


# --- Контракты фьючерсов (ClusterSource 1.2.0, SPEC-0019) --------------------------


def _row(name, kind, *, data_from=None, underlying=None, window=None, ident=None) -> dict:
    """Строка ``/instruments?kind=all`` ClusterSource 1.2.0."""
    return {
        "instrument": name, "id": ident or name, "type": kind, "data_from": data_from,
        "underlying": underlying,
        "window": None if window is None else {"from": window[0], "to": window[1]},
    }


def test_continuous_futures_are_replaced_by_contract_storages(tmp_path):
    now = datetime(2026, 10, 1, 12, 0)
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({})
    fake.rows = [
        _row("SBER", "share", data_from="2026-08-08"),
        _row("Si_CONTINUOUS", "continuous_futures", data_from="2026-08-08", ident="Si"),
        _row("SiU6", "futures_contract", data_from="2026-08-08", underlying="Si",
             window=("2026-03-20", "2026-09-17")),
        _row("SiZ6", "futures_contract", data_from="2026-08-08", underlying="Si",
             window=("2026-06-19", "2026-12-17")),
        # Актив без хранилищ контрактов (contracts: 0) — непрерывным рядом.
        _row("BR_CONTINUOUS", "continuous_futures", data_from="2026-09-20", ident="BR"),
        # Ключ без данных у ClusterSource не запрашивается.
        _row("GAZP", "share", data_from=None),
    ]
    clock = Clock(now)
    service = _service(path, fake, instruments=("SBER", "Si_CONTINUOUS", "BR_CONTINUOUS", "GAZP"),
                       start=datetime(2026, 1, 1), clock=clock)
    while service.run_cycle():
        pass
    requested = {call[0] for call in fake.calls}
    assert requested == {"SBER", "SiU6", "SiZ6", "BR_CONTINUOUS"}
    starts = {name: min(call[2] for call in fake.calls if call[0] == name) for name in requested}
    # Начало — data_from, а не …_FROM: пустые окна до него не запрашиваются.
    assert starts["SBER"] == datetime(2026, 8, 8)
    assert starts["BR_CONTINUOUS"] == datetime(2026, 9, 20)
    # Истёкший контракт грузится только до конца своего окна.
    assert max(call[3] for call in fake.calls if call[0] == "SiU6") == datetime(2026, 9, 18)
    status = service.status()
    assert status["replaced_by_contracts"] == {"Si_CONTINUOUS": ["SiU6", "SiZ6"]}
    assert {pair["instrument"] for pair in status["pairs"]} == requested
    assert all(pair["state"] == READY for pair in status["pairs"])

    fake.calls.clear()
    clock.now = now + timedelta(minutes=10)
    service.run_cycle()
    assert "SiU6" not in {call[0] for call in fake.calls}
    conn.close()


def test_archived_continuous_bar_yields_to_contract_bar(tmp_path):
    card = _contract("uid-siz6", "SiZ6", "2025-12-19 07:00:00", "2026-12-17 15:00:00")
    path, conn = _setup(tmp_path, instruments=[card])
    moment = datetime(2026, 1, 19, 7)
    # До перехода на контракты: непрерывный ряд (ClusterSource 1.1.0).
    fake = FakeClusterSource({"Si_CONTINUOUS": "continuous_futures"})
    fake.put(bar("Si_CONTINUOUS", "SiZ6", moment, label="DU2", uid="uid-siz6"))
    clock = Clock(NOW)
    service = _service(path, fake, instruments=("Si_CONTINUOUS",),
                       start=datetime(2026, 1, 18), clock=clock)
    service.run_cycle()
    before = CandleRepository(conn).current_generation()

    # ClusterSource 1.2.0: тот же бар — и в хранилище контракта SiZ6.
    fake.rows = [
        _row("Si_CONTINUOUS", "continuous_futures", data_from="2026-01-18", ident="Si"),
        _row("SiZ6", "futures_contract", data_from="2026-01-18", underlying="Si",
             window=("2025-12-19", "2026-12-17")),
    ]
    fake.put(bar("SiZ6", "SiZ6", moment, label="DU1", uid="uid-siz6"))
    clock.now = NOW + timedelta(minutes=10)
    service = _service(path, fake, instruments=("Si_CONTINUOUS",),
                       start=datetime(2026, 1, 18), clock=clock)
    service.run_cycle()
    with TestClient(_app(conn, path, service)) as client:
        current = _read(client, uid="uid-siz6")
        assert [(item["instrument"], item["label"]) for item in current["bars"]] == [
            ("SiZ6", "DU1")
        ]
        old = _read(client, uid="uid-siz6", generation=before)
        assert [item["instrument"] for item in old["bars"]] == ["Si_CONTINUOUS"]
        coverage = client.get("/api/v1/cluster-bars/coverage", params={
            "instrument_id": "uid-siz6", "interval": "5m", "classifier_version": VERSION,
        }).json()
    assert coverage["count"] == 1
    assert coverage["cs_instruments"] == ["SiZ6", "Si_CONTINUOUS"]
    conn.close()


def test_verify_has_no_roll_warnings_with_contract_storages(tmp_path):
    readiness_now = datetime(2026, 10, 12, 12, 0)
    conn = _db(tmp_path, _gold_chain())
    path = tmp_path / "readiness.db"
    fake = FakeClusterSource({})
    fake.rows = [
        _row("GOLD_CONTINUOUS", "continuous_futures", data_from="2026-08-01", ident="GD"),
        _row("GD-Z6", "futures_contract", data_from="2026-08-01", underlying="GD",
             window=("2026-07-01", "2026-10-09")),
        _row("GD-H7", "futures_contract", data_from="2026-08-01", underlying="GD",
             window=("2026-08-01", "2027-03-10")),
    ]
    day = datetime(2026, 9, 1, 7)
    while day < datetime(2026, 10, 12):
        # Хранилища держат оба контракта, в том числе в дни ролла 7–8 октября.
        if day < datetime(2026, 10, 10):
            fake.put(bar("GD-Z6", "GD-Z6", day, uid="gd-z6"))
        if day >= datetime(2026, 9, 15):
            fake.put(bar("GD-H7", "GD-H7", day, uid="gd-h7"))
        day += timedelta(days=1)
    service = _service(path, fake, instruments=("GOLD_CONTINUOUS",),
                       start=datetime(2026, 8, 1), clock=Clock(readiness_now))
    while service.run_cycle():
        pass
    assert "GOLD_CONTINUOUS" not in {call[0] for call in fake.calls}
    report = check_readiness(conn, now=readiness_now, rules=[RULES],
                             cluster_classifier_version=VERSION)
    assert [issue.code for issue in report.families[0].issues
            if issue.code.startswith("CLUSTER_BARS")] == []
    conn.close()


def test_unblocked_after_restart(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.errors = [ClusterSourceError("ключ", 401, "UNAUTHORIZED")]
    _service(path, fake, start=datetime(2026, 1, 18)).run_cycle()
    key = PairKey("SBER", "5m", VERSION)
    assert ClusterBarRepository(path).state(key)["state"] == BLOCKED
    # Ключ поправлен, сервис перезапущен — пара проверяется заново.
    restarted = _service(path, fake, start=datetime(2026, 1, 18))
    restarted.run_cycle()
    assert restarted.repository.state(key)["state"] == READY
    conn.close()


def test_reset_treats_cluster_bars_as_archive(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.put(bar("SBER", "SBER", datetime(2026, 1, 19, 7)))
    _service(path, fake, start=datetime(2026, 1, 18)).run_cycle()
    conn.close()
    with pytest.raises(DatabaseError, match="кластерные бары"):
        reset_database(path)
    assert reset_database(path, allow_import_loss=True)


def test_versions_are_append_only(tmp_path):
    path, conn = _setup(tmp_path)
    fake = FakeClusterSource({"SBER": "share"})
    fake.put(bar("SBER", "SBER", datetime(2026, 1, 19, 7)))
    _service(path, fake, start=datetime(2026, 1, 18)).run_cycle()
    with pytest.raises(Exception, match="append-only"):
        conn.execute("UPDATE cluster_bar_versions SET label='SD1'")
    conn.close()


# --- Клиент ----------------------------------------------------------------------


def test_client_sends_bearer_window_and_reads_problem(monkeypatch):
    requests = []

    def respond(request, timeout):
        requests.append((request, timeout))
        if "/bars?" in request.full_url and "tf=1h" in request.full_url:
            raise HTTPError(
                request.full_url, 503, "Busy", {"Retry-After": "2"},
                BytesIO(json.dumps({"code": "BUSY", "title": "Занят",
                                    "detail": "слот занят"}).encode()),
            )
        if request.full_url.endswith("/instruments?kind=all"):
            return BytesIO(b'{"instruments": [{"instrument": "SBER", "type": "share"}]}')
        return BytesIO(b'{"instrument": "SBER", "tf": "5m", "bars": []}')

    monkeypatch.setattr("src.cluster_import.client.urlopen", respond)
    client = ClusterSourceClient("http://127.0.0.1:8103", "cs-secret", timeout=7)
    assert client.instruments()[0]["instrument"] == "SBER"
    client.bars("SBER", "5m", datetime(2026, 1, 1), datetime(2026, 1, 8))
    with pytest.raises(ClusterSourceError) as busy:
        client.bars("SBER", "1h", datetime(2026, 1, 1), datetime(2026, 1, 8))
    assert (busy.value.status, busy.value.code, busy.value.retry_after) == (503, "BUSY", 2.0)
    assert "cs-secret" not in str(busy.value)
    url = requests[1][0].full_url
    assert "from=2026-01-01T00%3A00%3A00Z" in url and "to=2026-01-08T00%3A00%3A00Z" in url
    assert all(request.get_header("Authorization") == "Bearer cs-secret"
               for request, _ in requests)
    assert all(timeout == 7 for _, timeout in requests)
    assert all(request.get_method() == "GET" for request, _ in requests)
