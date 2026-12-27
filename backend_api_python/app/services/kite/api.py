"""Minimal Kite Connect v3 REST client.

Only the endpoints QuantDinger needs are implemented. Every request carries
``X-Kite-Version: 3`` and ``Authorization: token api_key:access_token``.
Reference: https://kite.trade/docs/connect/v3/
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import threading
import time
from typing import Any, Dict, Iterable, List, Optional
from urllib.parse import urlencode

import requests

KITE_API_BASE = "https://api.kite.trade"
KITE_LOGIN_BASE = "https://kite.zerodha.com/connect/login"
DEFAULT_TIMEOUT = 15

# Kite publishes per-endpoint request rates; these are process-local spacers,
# not a cross-process quota.
_MIN_INTERVAL_SEC = {
    "quote": 1.0,
    "historical": 1.0 / 3.0,
    "orders": 0.1,
    "default": 0.1,
}


class KiteApiError(RuntimeError):
    def __init__(self, message: str, *, error_type: str = "", status_code: int = 0):
        super().__init__(message)
        self.error_type = error_type
        self.status_code = status_code


class KiteTokenError(KiteApiError):
    """The access token is missing, expired, or revoked; a fresh login is required."""


class _Spacer:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next: Dict[str, float] = {}

    def wait(self, bucket: str) -> None:
        interval = _MIN_INTERVAL_SEC.get(bucket, _MIN_INTERVAL_SEC["default"])
        with self._lock:
            now = time.monotonic()
            start = max(now, self._next.get(bucket, 0.0))
            self._next[bucket] = start + interval
        delay = start - now
        if delay > 0:
            time.sleep(delay)


_spacer = _Spacer()


def kite_login_url(api_key: str, redirect_params: Optional[Dict[str, str]] = None) -> str:
    params = {"v": "3", "api_key": str(api_key or "").strip()}
    if redirect_params:
        params["redirect_params"] = urlencode(redirect_params)
    return f"{KITE_LOGIN_BASE}?{urlencode(params)}"


def session_checksum(api_key: str, request_token: str, api_secret: str) -> str:
    return hashlib.sha256(f"{api_key}{request_token}{api_secret}".encode("utf-8")).hexdigest()


class KiteApi:
    def __init__(
        self,
        api_key: str,
        access_token: str = "",
        *,
        timeout: int = DEFAULT_TIMEOUT,
        session: Optional[requests.Session] = None,
        base_url: str = KITE_API_BASE,
    ):
        self.api_key = str(api_key or "").strip()
        self.access_token = str(access_token or "").strip()
        self.timeout = max(3, min(int(timeout or DEFAULT_TIMEOUT), 60))
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()

    def __repr__(self) -> str:
        return f"KiteApi(api_key={self.api_key[:4]}***)"

    def _headers(self) -> Dict[str, str]:
        headers = {"X-Kite-Version": "3", "User-Agent": "QuantDinger/Kite"}
        if self.api_key and self.access_token:
            headers["Authorization"] = f"token {self.api_key}:{self.access_token}"
        return headers

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Any = None,
        data: Optional[Dict[str, Any]] = None,
        bucket: str = "default",
        raw: bool = False,
    ) -> Any:
        _spacer.wait(bucket)
        response = self.session.request(
            method.upper(),
            f"{self.base_url}{path}",
            params=params,
            data=data,
            headers=self._headers(),
            timeout=self.timeout,
        )
        if raw and response.ok:
            return response.content
        try:
            payload = response.json()
        except ValueError as exc:
            raise KiteApiError(
                f"HTTP {response.status_code}: invalid JSON response",
                status_code=response.status_code,
            ) from exc
        if not response.ok or (isinstance(payload, dict) and payload.get("status") == "error"):
            message = str((payload or {}).get("message") or f"HTTP {response.status_code}")
            error_type = str((payload or {}).get("error_type") or "")
            error_cls = KiteTokenError if error_type == "TokenException" else KiteApiError
            raise error_cls(message, error_type=error_type, status_code=response.status_code)
        return payload.get("data") if isinstance(payload, dict) else payload

    # ------------------------------------------------------------- session
    def generate_session(self, request_token: str, api_secret: str) -> Dict[str, Any]:
        data = self._request(
            "POST",
            "/session/token",
            data={
                "api_key": self.api_key,
                "request_token": str(request_token or "").strip(),
                "checksum": session_checksum(self.api_key, str(request_token or "").strip(), api_secret),
            },
        )
        if not isinstance(data, dict) or not data.get("access_token"):
            raise KiteApiError("Kite session response did not include an access token")
        return data

    def profile(self) -> Dict[str, Any]:
        return self._request("GET", "/user/profile") or {}

    def margins(self) -> Dict[str, Any]:
        return self._request("GET", "/user/margins") or {}

    # --------------------------------------------------------- market data
    def quote(self, instruments: Iterable[str]) -> Dict[str, Dict[str, Any]]:
        keys = [str(item) for item in instruments if str(item or "").strip()]
        if not keys:
            return {}
        out: Dict[str, Dict[str, Any]] = {}
        for start in range(0, len(keys), 500):
            chunk = keys[start:start + 500]
            data = self._request("GET", "/quote", params=[("i", key) for key in chunk], bucket="quote")
            if isinstance(data, dict):
                out.update(data)
        return out

    def instruments(self, exchange: str) -> List[Dict[str, str]]:
        content = self._request("GET", f"/instruments/{exchange}", raw=True)
        if content[:2] == b"\x1f\x8b":
            content = gzip.decompress(content)
        reader = csv.DictReader(io.StringIO(content.decode("utf-8")))
        return [dict(row) for row in reader]

    def historical(self, instrument_token: int, interval: str, start: str, end: str) -> List[List[Any]]:
        data = self._request(
            "GET",
            f"/instruments/historical/{int(instrument_token)}/{interval}",
            params={"from": start, "to": end, "continuous": 0, "oi": 0},
            bucket="historical",
        )
        candles = (data or {}).get("candles") if isinstance(data, dict) else None
        return candles if isinstance(candles, list) else []

    # -------------------------------------------------------------- orders
    def orders(self) -> List[Dict[str, Any]]:
        data = self._request("GET", "/orders")
        return [row for row in data or [] if isinstance(row, dict)]

    def order_history(self, order_id: str) -> List[Dict[str, Any]]:
        data = self._request("GET", f"/orders/{order_id}")
        return [row for row in data or [] if isinstance(row, dict)]

    def trades(self) -> List[Dict[str, Any]]:
        data = self._request("GET", "/trades")
        return [row for row in data or [] if isinstance(row, dict)]

    def place_order(self, variety: str, params: Dict[str, Any]) -> str:
        data = self._request("POST", f"/orders/{variety}", data=params, bucket="orders")
        order_id = str((data or {}).get("order_id") or "")
        if not order_id:
            raise KiteApiError("Kite order response did not include an order id")
        return order_id

    def cancel_order(self, variety: str, order_id: str) -> str:
        data = self._request("DELETE", f"/orders/{variety}/{order_id}", bucket="orders")
        return str((data or {}).get("order_id") or order_id)

    # ----------------------------------------------------------- portfolio
    def positions(self) -> Dict[str, List[Dict[str, Any]]]:
        data = self._request("GET", "/portfolio/positions") or {}
        return {
            "net": [row for row in data.get("net") or [] if isinstance(row, dict)],
            "day": [row for row in data.get("day") or [] if isinstance(row, dict)],
        }

    def holdings(self) -> List[Dict[str, Any]]:
        data = self._request("GET", "/portfolio/holdings")
        return [row for row in data or [] if isinstance(row, dict)]
