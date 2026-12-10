"""HTTP-клиент API чтения ClusterSource (только GET, только loopback)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


class ClusterSourceError(RuntimeError):
    """Ошибка запроса к ClusterSource: HTTP-код, ``code`` problem+json и ``Retry-After``."""

    def __init__(
        self,
        message: str,
        status: int | None = None,
        code: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.retry_after = retry_after


def iso_z(moment: datetime) -> str:
    """Наивный UTC → ISO 8601 с ``Z``, как время в запросах ClusterSource."""
    if moment.tzinfo is not None:
        moment = moment.astimezone(UTC).replace(tzinfo=None)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


class ClusterSourceClient:
    def __init__(self, base_url: str, token: str, *, timeout: float = 60.0) -> None:
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("Адрес ClusterSource должен начинаться с http:// или https://")
        if not token:
            raise ValueError("Для ClusterSource нужен ключ CLUSTER_SOURCE_API_TOKEN")
        self.base_url = base_url.rstrip("/")
        self._token = token
        self.timeout = timeout

    def _get(self, path: str, query: dict[str, str] | None = None) -> dict:
        url = self.base_url + path + ("?" + urlencode(query) if query else "")
        request = Request(
            url,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Accept": "application/hal+json, application/json",
            },
            method="GET",
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                result = json.load(response)
        except HTTPError as exc:
            try:
                problem = json.load(exc)
            except (ValueError, OSError):
                problem = {}
            if not isinstance(problem, dict):
                problem = {}
            retry_after = None
            raw_retry = exc.headers.get("Retry-After") if exc.headers else None
            if raw_retry:
                try:
                    retry_after = float(raw_retry)
                except ValueError:
                    retry_after = None
            detail = problem.get("detail") or problem.get("title") or f"HTTP {exc.code}"
            raise ClusterSourceError(
                f"ClusterSource: {detail}", exc.code, problem.get("code"), retry_after
            ) from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise ClusterSourceError(f"ClusterSource недоступен: {exc}") from exc
        except ValueError as exc:
            raise ClusterSourceError("ClusterSource вернул некорректный JSON") from exc
        if not isinstance(result, dict):
            raise ClusterSourceError("ClusterSource вернул не объект JSON")
        return result

    def instruments(self, kind: str = "all") -> list[dict]:
        """``GET /api/v1/instruments?kind=``: ключи хранения, типы, ``data_from``.

        ``kind=all`` (ClusterSource 1.2.0, SPEC-0019 G-7) — инструменты
        ``config.yaml`` и хранилища контрактов фьючерсов (``underlying``,
        ``window``). ClusterSource до 1.2.0 параметр не знает и отдаёт список
        ``config.yaml`` — тогда фьючерсы импортируются непрерывным рядом.
        """
        body = self._get("/api/v1/instruments", {"kind": kind})
        items = body.get("instruments")
        if not isinstance(items, list):
            raise ClusterSourceError("ClusterSource: в ответе instruments нет списка")
        return items

    def bars(self, instrument: str, timeframe: str, start: datetime, end: datetime) -> dict:
        """``GET /api/v1/bars`` одного окна ``[start, end)`` без фильтра меток."""
        return self._get(
            "/api/v1/bars",
            {"instrument": instrument, "tf": timeframe, "from": iso_z(start), "to": iso_z(end)},
        )
