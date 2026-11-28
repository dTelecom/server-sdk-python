"""Transport for authenticated Cloud requests."""

import math
import re
from typing import Any
from urllib.parse import quote

import httpx


def duration_to_minutes(value: str | float) -> int:
    if isinstance(value, str):
        match = re.fullmatch(
            r"\s*(\d+(?:\.\d+)?)\s*(s|secs?|seconds?|m|mins?|minutes?|h|hrs?|hours?|d|days?)?\s*",
            value,
            re.IGNORECASE,
        )
        if match is None:
            raise ValueError("invalid duration")
        unit = (match[2] or "s").lower()[0]
        seconds = float(match[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = value
    else:
        raise TypeError("duration must be seconds or a duration string")
    if not math.isfinite(seconds) or not 0 < seconds <= 86400:
        raise ValueError("duration must be positive and at most 24 hours")
    return math.ceil(seconds / 60)


def id_segment(value: str) -> str:
    if not value or value in (".", ".."):
        raise ValueError("expected a resource ID")
    return quote(value, safe="")


def idempotency(key: str, *, file: bool = False) -> dict[str, str]:
    if re.fullmatch(r"[!-~]{1,128}" if file else r"[A-Za-z0-9_-]{1,128}", key) is None:
        raise ValueError("invalid idempotency key")
    return {"Idempotency-Key": key}


def provided(**fields: Any) -> dict[str, Any]:
    return {name: value for name, value in fields.items() if value is not None}


class CloudApiError(Exception):
    def __init__(
        self,
        status: int,
        code: str,
        *,
        retry_after: float | None = None,
        request_id: str | None = None,
        detail: dict | None = None,
    ):
        super().__init__(f"dTelecom Cloud returned {status} {code}")
        self.status = status
        self.code = code
        self.retry_after = retry_after
        self.id = request_id
        self.detail = detail


def check_response(response: httpx.Response) -> None:
    if response.is_success:
        return
    try:
        data = response.json()
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}
    try:
        retry = float(response.headers.get("retry-after", "0"))
    except ValueError:
        retry = 0
    raise CloudApiError(
        response.status_code,
        data.get("error") or f"http_{response.status_code}",
        request_id=data.get("id"),
        detail=data.get("detail"),
        retry_after=retry if math.isfinite(retry) and retry > 0 else None,
    )


class CloudHTTP:
    def __init__(
        self, client: httpx.AsyncClient, base_url: str, api_key: str, api_secret: str
    ):
        self.client = client
        self.base_url = base_url.rstrip("/")
        self._auth = f"Bearer {api_key}:{api_secret}"

    def headers(self, extra: dict | None = None) -> dict:
        return {"Authorization": self._auth, **(extra or {})}

    async def request(
        self, method: str, path: str, *, headers: dict | None = None, **kwargs
    ) -> httpx.Response:
        response = await self.client.request(
            method,
            self.base_url + path,
            headers=self.headers(headers),
            follow_redirects=False,
            **kwargs,
        )
        check_response(response)
        return response

    async def json(self, method: str, path: str, **kwargs) -> dict:
        return (await self.request(method, path, **kwargs)).json()
