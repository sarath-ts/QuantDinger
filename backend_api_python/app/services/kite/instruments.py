"""Process-local cache of the daily Kite instrument dump for NSE and BSE."""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Dict, List, Optional

from app.services.kite.api import KiteApi
from app.utils.logger import get_logger

logger = get_logger(__name__)

SUPPORTED_EXCHANGES = ("NSE", "BSE")
_TTL_SEC = 6 * 3600
_FAILURE_BACKOFF_SEC = 60


@dataclass(frozen=True)
class KiteInstrument:
    exchange: str
    tradingsymbol: str
    instrument_token: int
    name: str
    tick_size: float
    lot_size: int
    instrument_type: str
    segment: str


_lock = threading.Lock()
_tables: Dict[str, Dict[str, KiteInstrument]] = {}
_loaded_at: Dict[str, float] = {}
_failed_at: Dict[str, float] = {}


def _parse(rows: List[Dict[str, str]], exchange: str) -> Dict[str, KiteInstrument]:
    table: Dict[str, KiteInstrument] = {}
    for row in rows:
        symbol = str(row.get("tradingsymbol") or "").strip().upper()
        if not symbol or str(row.get("exchange") or "").strip().upper() != exchange:
            continue
        try:
            token = int(row.get("instrument_token") or 0)
        except ValueError:
            continue
        if token <= 0:
            continue
        try:
            tick = float(row.get("tick_size") or 0.05)
        except ValueError:
            tick = 0.05
        try:
            lot = int(float(row.get("lot_size") or 1))
        except ValueError:
            lot = 1
        table[symbol] = KiteInstrument(
            exchange=exchange,
            tradingsymbol=symbol,
            instrument_token=token,
            name=str(row.get("name") or "").strip(),
            tick_size=tick if tick > 0 else 0.05,
            lot_size=lot if lot > 0 else 1,
            instrument_type=str(row.get("instrument_type") or "").strip().upper(),
            segment=str(row.get("segment") or "").strip().upper(),
        )
    return table


def _table(api: KiteApi, exchange: str) -> Dict[str, KiteInstrument]:
    now = time.monotonic()
    with _lock:
        table = _tables.get(exchange)
        fresh = table is not None and now - _loaded_at.get(exchange, 0.0) < _TTL_SEC
        backing_off = now - _failed_at.get(exchange, -_FAILURE_BACKOFF_SEC) < _FAILURE_BACKOFF_SEC
    if fresh or (backing_off and table is not None):
        return table
    if backing_off:
        return {}
    try:
        parsed = _parse(api.instruments(exchange), exchange)
    except Exception as exc:
        logger.warning("Kite instruments download failed for %s: %s", exchange, exc)
        with _lock:
            _failed_at[exchange] = now
        return table or {}
    if not parsed:
        with _lock:
            _failed_at[exchange] = now
        return table or {}
    with _lock:
        _tables[exchange] = parsed
        _loaded_at[exchange] = now
    return parsed


def lookup(api: KiteApi, exchange: str, tradingsymbol: str) -> Optional[KiteInstrument]:
    exchange = str(exchange or "").strip().upper()
    if exchange not in SUPPORTED_EXCHANGES:
        return None
    return _table(api, exchange).get(str(tradingsymbol or "").strip().upper())


def equities(api: KiteApi, exchange: str = "NSE") -> List[KiteInstrument]:
    """Cash-market equities (EQ) plus indices for symbol-master sync."""
    return [
        item for item in _table(api, exchange).values()
        if item.instrument_type == "EQ" or item.segment == "INDICES"
    ]


def reset_cache() -> None:
    with _lock:
        _tables.clear()
        _loaded_at.clear()
        _failed_at.clear()
