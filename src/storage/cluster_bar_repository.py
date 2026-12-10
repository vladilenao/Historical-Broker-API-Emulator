"""Архив кластерных баров ClusterSource на поколениях общего снимка.

Версии баров только добавляются (``cluster_bar_versions``): новая версия — новая
строка с номером из ``snapshot_generation``. Чтение с номером N видит для
каждого бара последнюю версию с ``generation <= N``; версия-удаление скрывает
бар. Окна импорта (``cluster_bar_windows``) версионированы так же, поэтому и
покрытие на снимке не меняется от последующих загрузок.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from src.cluster_import.mapping import InstrumentMatcher
from src.models import Instrument
from src.storage.instrument_repository import InstrumentRepository

TS_FORMAT = "%Y-%m-%d %H:%M:%S"

TIMEFRAMES: dict[str, timedelta] = {
    "1m": timedelta(minutes=1),
    "5m": timedelta(minutes=5),
    "15m": timedelta(minutes=15),
    "1h": timedelta(hours=1),
}

#: Лимит окна ``GET /api/v1/bars`` ClusterSource — как у его ``/candles``.
WINDOW_LIMITS: dict[str, timedelta] = {
    "1m": timedelta(days=2),
    "5m": timedelta(days=7),
    "15m": timedelta(days=31),
    "1h": timedelta(days=31),
}

#: Обязательные поля ``ClusterBar`` (SPEC-0017) без ``_links``.
BAR_FIELDS = (
    "instrument", "secid", "timeframe", "open_time", "revision", "quality",
    "quality_reasons", "classifier_version", "open", "high", "low", "close", "volume",
    "delta", "level_step", "poc_price", "poc_body_pos", "poc_bar_pos", "label", "kind",
    "direction", "grade", "none_reason", "gap_levels", "super", "delta_effect",
    "delta_peak_pos",
)
REVISIONS = ("preliminary", "final")


class ClusterContractError(ValueError):
    """Ответ ClusterSource не соответствует контракту SPEC-0017."""


class ClassifierVersionMismatch(ClusterContractError):
    """ClusterSource считает бары другой версией классификатора."""


class ClassifierParamsChanged(ClusterContractError):
    """Та же версия классификатора пришла с другими параметрами (нарушение G-6)."""


@dataclass(frozen=True)
class PairKey:
    cs_instrument: str
    timeframe: str
    classifier_version: str


@dataclass(frozen=True)
class WindowResult:
    generation: int | None
    bars: int
    inserted: int
    deleted: int
    final_changed: int


def fmt(moment: datetime) -> str:
    return moment.strftime(TS_FORMAT)


def parse_ts(value: str) -> datetime:
    return datetime.strptime(value, TS_FORMAT)


def parse_bar_time(value: Any) -> datetime:
    """Время ClusterSource (ISO 8601 с ``Z``) → наивный UTC."""
    if not isinstance(value, str):
        raise ClusterContractError(f"open_time должен быть строкой: {value!r}")
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ClusterContractError(f"Некорректное open_time: {value!r}") from exc
    if moment.tzinfo is None:
        raise ClusterContractError(f"open_time без часового пояса: {value!r}")
    return moment.astimezone(UTC).replace(tzinfo=None)


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# Последняя версия бара в поколении: более новой строки того же ключа нет.
_LATEST = """NOT EXISTS (
    SELECT 1 FROM cluster_bar_versions AS n
    WHERE n.cs_instrument = v.cs_instrument AND n.timeframe = v.timeframe
      AND n.classifier_version = v.classifier_version AND n.open_time = v.open_time
      AND n.generation > v.generation AND n.generation <= ?)"""
_UNBOUNDED = 2**62

# Один момент UID из двух ключей ClusterSource — непрерывного ряда и хранилища
# контракта (SPEC-0019): берётся бар контракта (``instrument == secid``), если он
# виден в поколении. Так архив непрерывного ряда, загруженный до перехода на
# контракты, не даёт второго бара на ``uid``.
_PREFERRED = """(v.cs_instrument = v.secid OR NOT EXISTS (
    SELECT 1 FROM cluster_bar_versions AS o
    WHERE o.instrument_uid = v.instrument_uid AND o.timeframe = v.timeframe
      AND o.classifier_version = v.classifier_version AND o.open_time = v.open_time
      AND o.cs_instrument = o.secid AND o.cs_instrument != v.cs_instrument
      AND o.deleted = 0 AND o.generation <= ?
      AND NOT EXISTS (
        SELECT 1 FROM cluster_bar_versions AS n2
        WHERE n2.cs_instrument = o.cs_instrument AND n2.timeframe = o.timeframe
          AND n2.classifier_version = o.classifier_version AND n2.open_time = o.open_time
          AND n2.generation > o.generation AND n2.generation <= ?)))"""


@dataclass(frozen=True)
class _Parsed:
    open_time: str
    secid: str | None
    uid: str | None
    reason: str | None
    revision: str
    quality: str
    label: str
    bar_json: str
    sha: str


class ClusterBarRepository:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000")
        return conn

    def _read(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        conn = self._connect()
        try:
            return conn.execute(sql, tuple(params)).fetchall()
        finally:
            conn.close()

    # --- Общее ----------------------------------------------------------------

    def instruments(self) -> list[Instrument]:
        conn = self._connect()
        try:
            return InstrumentRepository(conn).all()
        finally:
            conn.close()

    def current_generation(self) -> int:
        row = self._read("SELECT COALESCE(MAX(value), 0) AS value FROM snapshot_generation")
        return int(row[0]["value"])

    # --- Прогресс пар ---------------------------------------------------------

    def ensure_state(self, key: PairKey, start_from: datetime) -> dict[str, Any]:
        """Создаёт прогресс пары; более раннее начало истории перечитывает всё с него.

        Перечитанные неизменные бары новых версий не создают, поэтому сдвиг начала
        раньше стоит только запросов, а не места.
        """
        start = fmt(start_from)
        conn = self._connect()
        try:
            with conn:
                row = conn.execute(
                    "SELECT start_from FROM cluster_import_state WHERE cs_instrument=? "
                    "AND timeframe=? AND classifier_version=?",
                    (key.cs_instrument, key.timeframe, key.classifier_version),
                ).fetchone()
                if row is None:
                    conn.execute(
                        "INSERT INTO cluster_import_state(cs_instrument,timeframe,"
                        "classifier_version,start_from,fetched_through,state) "
                        "VALUES(?,?,?,?,?,'backfilling')",
                        (key.cs_instrument, key.timeframe, key.classifier_version, start, start),
                    )
                elif start < row["start_from"]:
                    conn.execute(
                        "UPDATE cluster_import_state SET start_from=?, fetched_through=?, "
                        "state='backfilling' WHERE cs_instrument=? AND timeframe=? "
                        "AND classifier_version=?",
                        (start, start, key.cs_instrument, key.timeframe, key.classifier_version),
                    )
        finally:
            conn.close()
        state = self.state(key)
        assert state is not None
        return state

    def state(self, key: PairKey) -> dict[str, Any] | None:
        rows = self._read(
            "SELECT * FROM cluster_import_state WHERE cs_instrument=? AND timeframe=? "
            "AND classifier_version=?",
            (key.cs_instrument, key.timeframe, key.classifier_version),
        )
        return dict(rows[0]) if rows else None

    def set_state(self, key: PairKey, state: str, error: str | None) -> None:
        conn = self._connect()
        try:
            with conn:
                conn.execute(
                    "UPDATE cluster_import_state SET state=?, last_error=? WHERE "
                    "cs_instrument=? AND timeframe=? AND classifier_version=?",
                    (state, error, key.cs_instrument, key.timeframe, key.classifier_version),
                )
        finally:
            conn.close()

    def first_preliminary(
        self, key: PairKey, not_before: datetime | None = None
    ) -> datetime | None:
        """Самое раннее ``open_time`` бара пары, последняя версия которого ``preliminary``."""
        row = self._read(
            f"""SELECT MIN(v.open_time) AS open_time FROM cluster_bar_versions AS v
               WHERE v.cs_instrument=? AND v.timeframe=? AND v.classifier_version=?
                 AND v.revision='preliminary' AND v.deleted=0 AND v.open_time>=?
                 AND {_LATEST}""",
            (key.cs_instrument, key.timeframe, key.classifier_version,
             fmt(not_before) if not_before else "", _UNBOUNDED),
        )[0]
        return None if row["open_time"] is None else parse_ts(row["open_time"])

    # --- Запись окна ----------------------------------------------------------

    def apply_window(
        self,
        key: PairKey,
        window_from: datetime,
        window_to: datetime,
        body: dict[str, Any],
        matcher: InstrumentMatcher,
        cs_type: str | None,
        *,
        advance_to: datetime | None = None,
        now: datetime | None = None,
    ) -> WindowResult:
        """Применяет ответ ``/api/v1/bars`` за окно ``[window_from, window_to)``.

        Одна транзакция и одно поколение: изменившиеся бары, удаления исчезнувших,
        запись окна и курсор пары. Неизменный повтор окна ничего не пишет.
        """
        classifier, parsed = self._parse(key, window_from, window_to, body, matcher, cs_type)
        params_json = canonical(classifier)
        params_sha = _sha(params_json)
        fetched_at = (now or datetime.now(UTC).replace(tzinfo=None)).strftime(TS_FORMAT)
        wf, wt = fmt(window_from), fmt(window_to)
        ident = (key.cs_instrument, key.timeframe, key.classifier_version)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            known = conn.execute(
                "SELECT params_sha256 FROM cluster_bar_classifiers "
                "WHERE classifier_version=? AND cs_instrument=?",
                (key.classifier_version, key.cs_instrument),
            ).fetchone()
            if known is not None and known["params_sha256"] != params_sha:
                raise ClassifierParamsChanged(
                    f"{key.cs_instrument}: параметры классификатора {key.classifier_version} "
                    f"изменились без смены версии: {params_json}"
                )
            latest = {
                row["open_time"]: row
                for row in conn.execute(
                    f"""SELECT v.open_time, v.bar_sha256, v.bar_json, v.instrument_uid,
                              v.secid, v.revision, v.deleted
                       FROM cluster_bar_versions AS v
                       WHERE v.cs_instrument=? AND v.timeframe=? AND v.classifier_version=?
                         AND v.open_time>=? AND v.open_time<? AND {_LATEST}""",
                    (*ident, wf, wt, _UNBOUNDED),
                )
            }
            rows: list[tuple[Any, ...]] = []
            final_changed = 0
            seen = set()
            for bar in parsed:
                seen.add(bar.open_time)
                previous = latest.get(bar.open_time)
                if (
                    previous is not None
                    and not previous["deleted"]
                    and previous["bar_sha256"] == bar.sha
                    and previous["instrument_uid"] == bar.uid
                ):
                    continue
                if (
                    previous is not None
                    and not previous["deleted"]
                    and previous["revision"] == "final"
                    and previous["bar_sha256"] != bar.sha
                ):
                    final_changed += 1
                rows.append((bar.open_time, bar.secid, bar.uid, bar.reason, bar.revision,
                             bar.quality, bar.label, 0, bar.bar_json, bar.sha))
            deleted = 0
            for open_time, previous in latest.items():
                if open_time in seen or previous["deleted"]:
                    continue
                if previous["revision"] == "final":
                    final_changed += 1
                deleted += 1
                rows.append((open_time, previous["secid"], previous["instrument_uid"], None,
                             "", "", "", 1, previous["bar_json"], previous["bar_sha256"]))
            covered = conn.execute(
                "SELECT 1 FROM cluster_bar_windows WHERE cs_instrument=? AND timeframe=? "
                "AND classifier_version=? AND window_from<=? AND window_to>=? LIMIT 1",
                (*ident, wf, wt),
            ).fetchone()
            generation: int | None = None
            if rows or covered is None or known is None:
                generation = _next_generation(conn)
                conn.executemany(
                    """INSERT INTO cluster_bar_versions
                       (cs_instrument,timeframe,classifier_version,open_time,generation,secid,
                        instrument_uid,unmapped_reason,revision,quality,label,deleted,bar_json,
                        bar_sha256,fetched_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    [(*ident, row[0], generation, *row[1:], fetched_at) for row in rows],
                )
                conn.execute(
                    "INSERT INTO cluster_bar_windows(cs_instrument,timeframe,classifier_version,"
                    "window_from,window_to,generation,bars,fetched_at) VALUES(?,?,?,?,?,?,?,?)",
                    (*ident, wf, wt, generation, len(parsed), fetched_at),
                )
                if known is None:
                    conn.execute(
                        "INSERT INTO cluster_bar_classifiers(classifier_version,cs_instrument,"
                        "params_json,params_sha256,first_generation,first_seen_at) "
                        "VALUES(?,?,?,?,?,?)",
                        (key.classifier_version, key.cs_instrument, params_json, params_sha,
                         generation, fetched_at),
                    )
            conn.execute(
                "UPDATE cluster_import_state SET fetched_through=MAX(fetched_through, ?), "
                "final_changed=final_changed+?, last_success_at=?, last_error=NULL "
                "WHERE cs_instrument=? AND timeframe=? AND classifier_version=?",
                (fmt(advance_to) if advance_to else "", final_changed, fetched_at, *ident),
            )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return WindowResult(generation, len(parsed), len(rows) - deleted, deleted, final_changed)

    @staticmethod
    def _parse(
        key: PairKey,
        window_from: datetime,
        window_to: datetime,
        body: dict[str, Any],
        matcher: InstrumentMatcher,
        cs_type: str | None,
    ) -> tuple[dict[str, Any], list[_Parsed]]:
        if body.get("instrument") != key.cs_instrument or body.get("tf") != key.timeframe:
            raise ClusterContractError(
                f"Ответ относится к {body.get('instrument')}/{body.get('tf')}, "
                f"а запрошен {key.cs_instrument}/{key.timeframe}"
            )
        classifier = body.get("classifier")
        if not isinstance(classifier, dict) or not isinstance(classifier.get("version"), str):
            raise ClusterContractError("В ответе нет объекта classifier с version")
        if classifier["version"] != key.classifier_version:
            raise ClassifierVersionMismatch(
                f"ClusterSource считает бары версией {classifier['version']}, "
                f"а настроена {key.classifier_version}"
            )
        items = body.get("bars")
        if not isinstance(items, list):
            raise ClusterContractError("В ответе нет списка bars")
        parsed: list[_Parsed] = []
        seen: set[str] = set()
        for item in items:
            if not isinstance(item, dict):
                raise ClusterContractError("Бар должен быть объектом")
            bar = {name: value for name, value in item.items() if name != "_links"}
            missing = [name for name in BAR_FIELDS if name not in bar]
            if missing:
                raise ClusterContractError(f"В баре нет полей: {', '.join(missing)}")
            if (
                bar["instrument"] != key.cs_instrument
                or bar["timeframe"] != key.timeframe
                or bar["classifier_version"] != key.classifier_version
            ):
                raise ClusterContractError(
                    "Бар относится к другому инструменту, таймфрейму или версии классификатора"
                )
            if bar["revision"] not in REVISIONS:
                raise ClusterContractError(f"Неизвестная ревизия бара: {bar['revision']!r}")
            moment = parse_bar_time(bar["open_time"])
            if not window_from <= moment < window_to:
                raise ClusterContractError(f"Бар {bar['open_time']} вне окна запроса")
            open_time = fmt(moment)
            if open_time in seen:
                raise ClusterContractError(f"Бар {bar['open_time']} повторяется в ответе")
            seen.add(open_time)
            secid = bar["secid"] if isinstance(bar["secid"], str) else None
            uid = bar.get("uid")
            if uid is not None and (not isinstance(uid, str) or not uid):
                raise ClusterContractError(f"uid бара должен быть строкой или null: {uid!r}")
            match = matcher.match(cs_type, secid, moment, uid)
            text = canonical(bar)
            parsed.append(_Parsed(open_time, secid, match.uid, match.reason, str(bar["revision"]),
                                  str(bar["quality"]), str(bar["label"]), text, _sha(text)))
        return classifier, parsed

    def remap(self, key: PairKey, matcher: InstrumentMatcher, cs_type: str | None,
              now: datetime | None = None) -> int:
        """Повторяет сопоставление баров без UID; найденные — новыми версиями с UID."""
        ident = (key.cs_instrument, key.timeframe, key.classifier_version)
        fetched_at = (now or datetime.now(UTC).replace(tzinfo=None)).strftime(TS_FORMAT)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            pending = conn.execute(
                f"""SELECT v.* FROM cluster_bar_versions AS v
                   WHERE v.cs_instrument=? AND v.timeframe=? AND v.classifier_version=?
                     AND v.instrument_uid IS NULL AND v.deleted=0 AND {_LATEST}""",
                (*ident, _UNBOUNDED),
            ).fetchall()
            rows = []
            for row in pending:
                match = matcher.match(cs_type, row["secid"], parse_ts(row["open_time"]),
                                      json.loads(row["bar_json"]).get("uid"))
                if match.uid is not None:
                    rows.append((row, match.uid))
            if rows:
                generation = _next_generation(conn)
                for row, uid in rows:
                    conn.execute(
                        """INSERT INTO cluster_bar_versions
                           (cs_instrument,timeframe,classifier_version,open_time,generation,
                            secid,instrument_uid,unmapped_reason,revision,quality,label,deleted,
                            bar_json,bar_sha256,fetched_at)
                           VALUES(?,?,?,?,?,?,?,NULL,?,?,?,0,?,?,?)""",
                        (*ident, row["open_time"], generation, row["secid"], uid,
                         row["revision"], row["quality"], row["label"], row["bar_json"],
                         row["bar_sha256"], fetched_at),
                    )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()
        return len(rows)

    # --- Чтение на снимке -------------------------------------------------------

    def bars(
        self,
        instrument_uid: str,
        timeframe: str,
        classifier_version: str,
        generation: int,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        after: datetime | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """Видимые в поколении бары UID по возрастанию ``open_time`` (границы включительны)."""
        sql, params = self._visible(instrument_uid, timeframe, classifier_version, generation,
                                    start, end)
        if after is not None:
            sql += " AND v.open_time > ?"
            params.append(fmt(after))
        sql += " ORDER BY v.open_time, v.cs_instrument = v.secid DESC, v.cs_instrument"
        rows = self._read(f"SELECT v.open_time, v.bar_json {sql}", params)
        result: list[dict[str, Any]] = []
        previous = None
        for row in rows:
            # Страховка к _PREFERRED: один момент — один бар, бар контракта первым.
            if row["open_time"] == previous:
                continue
            previous = row["open_time"]
            result.append(json.loads(row["bar_json"]))
            if limit is not None and len(result) >= limit:
                break
        return result

    @staticmethod
    def _visible(
        instrument_uid: str,
        timeframe: str,
        classifier_version: str,
        generation: int,
        start: datetime | None,
        end: datetime | None,
    ) -> tuple[str, list[Any]]:
        sql = f"""FROM cluster_bar_versions AS v
            WHERE v.instrument_uid=? AND v.timeframe=? AND v.classifier_version=?
              AND v.generation<=? AND v.deleted=0 AND {_LATEST} AND {_PREFERRED}"""
        params: list[Any] = [instrument_uid, timeframe, classifier_version, generation,
                             generation, generation, generation]
        if start is not None:
            sql += " AND v.open_time >= ?"
            params.append(fmt(start))
        if end is not None:
            sql += " AND v.open_time <= ?"
            params.append(fmt(end))
        return sql, params

    def cs_instruments(self, instrument_uid: str, timeframe: str | None,
                       classifier_version: str, generation: int) -> list[str]:
        sql = ("SELECT DISTINCT cs_instrument FROM cluster_bar_versions WHERE instrument_uid=? "
               "AND classifier_version=? AND generation<=?")
        params: list[Any] = [instrument_uid, classifier_version, generation]
        if timeframe is not None:
            sql += " AND timeframe=?"
            params.append(timeframe)
        return [row["cs_instrument"] for row in self._read(sql + " ORDER BY 1", params)]

    def classifier(self, instrument_uid: str, classifier_version: str,
                   generation: int) -> dict[str, Any] | None:
        names = self.cs_instruments(instrument_uid, None, classifier_version, generation)
        for name in names:
            rows = self._read(
                "SELECT params_json FROM cluster_bar_classifiers WHERE classifier_version=? "
                "AND cs_instrument=? AND first_generation<=?",
                (classifier_version, name, generation),
            )
            if rows:
                return json.loads(rows[0]["params_json"])
        return None

    def windows(self, cs_instruments: Iterable[str], timeframe: str, classifier_version: str,
                generation: int) -> list[tuple[datetime, datetime]]:
        """Объединённые окна импорта ключей, видимые в поколении."""
        spans: list[tuple[datetime, datetime]] = []
        for name in cs_instruments:
            spans.extend(
                (parse_ts(row["window_from"]), parse_ts(row["window_to"]))
                for row in self._read(
                    "SELECT window_from, window_to FROM cluster_bar_windows WHERE "
                    "cs_instrument=? AND timeframe=? AND classifier_version=? AND generation<=?",
                    (name, timeframe, classifier_version, generation),
                )
            )
        return merge_spans(spans)

    def coverage(
        self,
        instrument_uid: str,
        timeframe: str,
        classifier_version: str,
        generation: int,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> dict[str, Any]:
        sql, params = self._visible(instrument_uid, timeframe, classifier_version, generation,
                                    start, end)
        row = self._read(
            f"""SELECT COUNT(*) AS count, MIN(v.open_time) AS first_bar,
                      MAX(v.open_time) AS last_bar,
                      COALESCE(SUM(v.revision='preliminary'), 0) AS preliminary,
                      COALESCE(SUM(v.quality!='ok'), 0) AS quality_not_ok,
                      COALESCE(SUM(v.label='NONE'), 0) AS labels_none,
                      COUNT(DISTINCT date(v.open_time, '+3 hours')) AS trading_days,
                      MIN(CASE WHEN v.revision='preliminary' THEN v.open_time END)
                          AS first_preliminary
               {sql}""",
            params,
        )[0]
        names = self.cs_instruments(instrument_uid, timeframe, classifier_version, generation)
        imported = clip_spans(self.windows(names, timeframe, classifier_version, generation),
                              start, end)
        if row["first_preliminary"] is not None:
            final_through = row["first_preliminary"]
        elif imported:
            final_through = fmt(imported[-1][1])
        else:
            final_through = None
        return {
            "cs_instruments": names,
            "imported": [{"from": fmt(lower), "to": fmt(upper)} for lower, upper in imported],
            "first_bar": row["first_bar"],
            "last_bar": row["last_bar"],
            "count": int(row["count"]),
            "final_through": final_through,
            "preliminary": int(row["preliminary"]),
            "quality_not_ok": int(row["quality_not_ok"]),
            "labels_none": int(row["labels_none"]),
            "trading_days": int(row["trading_days"]),
        }

    def bar_days(self, instrument_uid: str, timeframe: str, classifier_version: str,
                 generation: int) -> set[str]:
        """Торговые даты МСК, в которые у UID есть видимый бар."""
        sql, params = self._visible(instrument_uid, timeframe, classifier_version, generation,
                                    None, None)
        rows = self._read(f"SELECT DISTINCT date(v.open_time, '+3 hours') AS day {sql}", params)
        return {row["day"] for row in rows}

    def unmapped(self, classifier_version: str) -> list[dict[str, Any]]:
        """Последние версии баров без UID, по ключу, secid и причине."""
        rows = self._read(
            f"""SELECT v.cs_instrument AS instrument, v.secid, v.unmapped_reason AS reason,
                      MIN(date(v.open_time, '+3 hours')) AS first_day,
                      MAX(date(v.open_time, '+3 hours')) AS last_day, COUNT(*) AS bars
               FROM cluster_bar_versions AS v
               WHERE v.classifier_version=? AND v.instrument_uid IS NULL AND v.deleted=0
                 AND {_LATEST}
               GROUP BY v.cs_instrument, v.secid, v.unmapped_reason
               ORDER BY v.cs_instrument, first_day""",
            (classifier_version, _UNBOUNDED),
        )
        return [dict(row) for row in rows]

    def uid_mismatches(self, classifier_version: str) -> list[dict[str, Any]]:
        """Бары, у которых ``uid`` ClusterSource расходится с карточкой по ``secid`` и дате."""
        rows = self._read(
            f"""SELECT v.cs_instrument AS instrument, v.secid,
                      json_extract(v.bar_json, '$.uid') AS cluster_source_uid,
                      MIN(date(v.open_time, '+3 hours')) AS first_day,
                      MAX(date(v.open_time, '+3 hours')) AS last_day, COUNT(*) AS bars
               FROM cluster_bar_versions AS v
               WHERE v.classifier_version=? AND v.instrument_uid IS NULL AND v.deleted=0
                 AND v.unmapped_reason='uid_mismatch' AND {_LATEST}
               GROUP BY v.cs_instrument, v.secid, cluster_source_uid
               ORDER BY v.cs_instrument, first_day""",
            (classifier_version, _UNBOUNDED),
        )
        return [dict(row) for row in rows]

    def has_bars(self, classifier_version: str) -> bool:
        return bool(self._read(
            "SELECT 1 FROM cluster_bar_versions WHERE classifier_version=? LIMIT 1",
            (classifier_version,),
        ))

    def timeframes(self, classifier_version: str) -> list[str]:
        rows = self._read(
            "SELECT DISTINCT timeframe FROM cluster_bar_windows WHERE classifier_version=?",
            (classifier_version,),
        )
        return sorted((row["timeframe"] for row in rows), key=list(TIMEFRAMES).index)


def _next_generation(conn: sqlite3.Connection) -> int:
    conn.execute("UPDATE snapshot_generation SET value=value+1 WHERE id=1")
    return int(conn.execute("SELECT value FROM snapshot_generation WHERE id=1").fetchone()[0])


def merge_spans(spans: Iterable[tuple[datetime, datetime]]) -> list[tuple[datetime, datetime]]:
    merged: list[tuple[datetime, datetime]] = []
    for lower, upper in sorted(spans):
        if merged and lower <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], upper))
        else:
            merged.append((lower, upper))
    return merged


def clip_spans(spans: list[tuple[datetime, datetime]], start: datetime | None,
               end: datetime | None) -> list[tuple[datetime, datetime]]:
    result = []
    for lower, upper in spans:
        if start is not None:
            lower = max(lower, start)
        if end is not None:
            upper = min(upper, end)
        if lower < upper:
            result.append((lower, upper))
    return result
