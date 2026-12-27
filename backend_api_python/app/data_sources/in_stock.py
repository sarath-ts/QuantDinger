"""Indian equities (NSE / BSE) data source.

Primary provider is Zerodha Kite Connect, using the deployment Kite app
configured in System Settings (KITE_API_KEY / KITE_API_SECRET) and its daily
login session. Without an active Kite session, K-lines fall back to Yahoo
Finance (``.NS`` / ``.BO``); quotes are Kite-only because Yahoo does not
provide a trustworthy observation time for live execution.

Kite reports exchange-local (IST) timestamps; candles are normalized to Unix
seconds. Daily and weekly labels are IST midnight of the session date.
"""
from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from app.data_sources.base import BaseDataSource, TIMEFRAME_SECONDS
from app.data_sources.errors import MarketDataFailure, classify_market_data_failure
from app.services.kite import instruments
from app.services.kite.api import KiteApi, KiteApiError, KiteTokenError
from app.services.kite.sessions import deployment_kite_app, invalidate_session, load_session
from app.services.kite.symbols import canonical_in_symbol, kite_instrument_key, parse_in_symbol, yahoo_symbol
from app.utils.logger import get_logger

logger = get_logger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))
SESSION_OPEN_MINUTES = 9 * 60 + 15

# timeframe -> (Kite interval, source seconds, max days per Kite request)
_KITE_INTERVALS: Dict[str, Tuple[str, int, int]] = {
    "1m": ("minute", 60, 60),
    "3m": ("3minute", 180, 100),
    "5m": ("5minute", 300, 100),
    "15m": ("15minute", 900, 200),
    "30m": ("30minute", 1800, 200),
    "1H": ("60minute", 3600, 400),
    "4H": ("60minute", 3600, 400),
    "1D": ("day", 86400, 2000),
    "1W": ("day", 86400, 2000),
}
# Approximate regular-session bars per trading day, used to size history windows.
_BARS_PER_DAY = {"minute": 375, "3minute": 125, "5minute": 75, "15minute": 25,
                 "30minute": 13, "60minute": 7, "day": 1}
_MAX_WINDOWS = 40

_YF_INTERVALS = {"1m": ("1m", 7), "5m": ("5m", 59), "15m": ("15m", 59), "30m": ("30m", 59),
                 "1H": ("60m", 729), "4H": ("60m", 729), "1D": ("1d", 0), "1W": ("1d", 0)}

_QUOTE_CACHE_TTL_SEC = 2.0


def _kite_time(value: Any) -> Optional[int]:
    if isinstance(value, datetime):
        stamp = value if value.tzinfo else value.replace(tzinfo=IST)
        return int(stamp.timestamp())
    text = str(value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S%z", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            stamp = datetime.strptime(text, fmt)
        except ValueError:
            continue
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=IST)
        return int(stamp.timestamp())
    return None


def _ist_day_start(ts: int) -> datetime:
    local = datetime.fromtimestamp(ts, IST)
    return local.replace(hour=0, minute=0, second=0, microsecond=0)


def resample_in_session(klines: List[Dict[str, Any]], timeframe: str) -> List[Dict[str, Any]]:
    """Aggregate sorted bars into 4H session buckets (anchored at 09:15 IST) or IST weeks."""
    out: List[Dict[str, Any]] = []
    current: Optional[Dict[str, Any]] = None
    for bar in klines:
        ts = int(bar["time"])
        day = _ist_day_start(ts)
        if timeframe == "1W":
            bucket = int((day - timedelta(days=day.weekday())).timestamp())
        else:
            session_open = int(day.timestamp()) + SESSION_OPEN_MINUTES * 60
            bucket = session_open + max(0, (ts - session_open)) // 14400 * 14400
        if current is None or current["time"] != bucket:
            if current is not None:
                out.append(current)
            current = dict(bar, time=bucket)
            continue
        current["high"] = max(current["high"], bar["high"])
        current["low"] = min(current["low"], bar["low"])
        current["close"] = bar["close"]
        current["volume"] = round(current["volume"] + bar["volume"], 2)
    if current is not None:
        out.append(current)
    return out


class INStockDataSource(BaseDataSource):
    """NSE / BSE equities and indices via Kite Connect, with a Yahoo candle fallback."""

    name = "INStock/kite"

    def __init__(self) -> None:
        self._last_failure: Optional[MarketDataFailure] = None
        self._quote_lock = threading.Lock()
        self._quote_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}

    def get_last_failure(self) -> Optional[MarketDataFailure]:
        return self._last_failure

    # --------------------------------------------------------------- Kite
    def _kite(self) -> Optional[KiteApi]:
        app = deployment_kite_app()
        session = load_session(app)
        if session is None:
            return None
        return KiteApi(app.api_key, session.access_token)

    def _handle_kite_error(self, api: KiteApi, exc: Exception, symbol: str, timeframe: str = "") -> None:
        if isinstance(exc, KiteTokenError):
            logger.warning("Kite session rejected (%s); a fresh Kite login is required", exc)
            invalidate_session(api.api_key, api.access_token)
        else:
            logger.warning("Kite request failed for %s: %s", symbol, exc)
        self._last_failure = classify_market_data_failure(exc, exchange_id="kite", symbol=symbol, timeframe=timeframe)

    def _kite_klines(self, api: KiteApi, symbol: str, timeframe: str, limit: int,
                     before_time: Optional[int], after_time: Optional[int]) -> List[Dict[str, Any]]:
        exchange, tradingsymbol = parse_in_symbol(symbol)
        instrument = instruments.lookup(api, exchange, tradingsymbol)
        if instrument is None:
            logger.info("Kite instrument not found: %s:%s", exchange, tradingsymbol)
            return []
        interval, _, max_days = _KITE_INTERVALS[timeframe]
        factor = 6 if timeframe == "1W" else 3 if timeframe == "4H" else 1
        wanted = max(1, int(limit)) * factor
        bars_per_day = _BARS_PER_DAY[interval]

        end = datetime.fromtimestamp(before_time, IST) if before_time else datetime.now(IST)
        floor = datetime.fromtimestamp(after_time, IST) if after_time is not None else None
        rows: Dict[int, Dict[str, Any]] = {}
        window_end = end
        empty_windows = 0
        for _ in range(_MAX_WINDOWS):
            if floor is None:
                remaining = max(wanted - len(rows), 1)
                span_days = min(max_days, int(remaining / bars_per_day * 1.6) + 4)
            else:
                span_days = max_days
            window_start = window_end - timedelta(days=span_days)
            if floor is not None and window_start < floor:
                window_start = floor
            candles = api.historical(
                instrument.instrument_token,
                interval,
                window_start.strftime("%Y-%m-%d %H:%M:%S"),
                window_end.strftime("%Y-%m-%d %H:%M:%S"),
            )
            added = 0
            for candle in candles:
                if not isinstance(candle, (list, tuple)) or len(candle) < 6:
                    continue
                ts = _kite_time(candle[0])
                if ts is None:
                    continue
                if ts not in rows:
                    added += 1
                rows[ts] = self.format_kline(ts, candle[1], candle[2], candle[3], candle[4], candle[5] or 0)
            empty_windows = 0 if added else empty_windows + 1
            if floor is not None and window_start <= floor:
                break
            if floor is None and len(rows) >= wanted:
                break
            if empty_windows >= 2:
                break
            window_end = window_start - timedelta(seconds=1)
        return [rows[key] for key in sorted(rows)]

    # -------------------------------------------------------------- Yahoo
    def _yahoo_klines(self, symbol: str, timeframe: str, limit: int,
                      before_time: Optional[int], after_time: Optional[int]) -> List[Dict[str, Any]]:
        yf_sym = yahoo_symbol(symbol)
        spec = _YF_INTERVALS.get(timeframe)
        if not yf_sym or not spec:
            return []
        try:
            import yfinance as yf
            from app.data_sources.asia_stock_kline import _bars_from_yfinance_df
        except ImportError:
            return []
        interval, max_days = spec
        seconds = TIMEFRAME_SECONDS.get(timeframe, 86400)
        end = datetime.fromtimestamp(before_time, timezone.utc) if before_time else datetime.now(timezone.utc)
        if after_time is not None:
            start = datetime.fromtimestamp(after_time, timezone.utc)
        else:
            trading_days = max(2, int(limit * seconds / (6.25 * 3600)) + 2) if seconds < 86400 else int(limit * seconds / 86400 * 1.6) + 10
            start = end - timedelta(days=trading_days)
        if max_days:
            start = max(start, end - timedelta(days=max_days))
        try:
            df = yf.Ticker(yf_sym).history(
                start=start.strftime("%Y-%m-%d"),
                end=(end + timedelta(days=1)).strftime("%Y-%m-%d"),
                interval=interval,
            )
        except Exception as exc:
            logger.warning("Yahoo K-line fallback failed for %s: %s", yf_sym, exc)
            self._last_failure = classify_market_data_failure(exc, exchange_id="yahoo", symbol=symbol, timeframe=timeframe)
            return []
        return _bars_from_yfinance_df(df)

    # ------------------------------------------------------------- public
    def get_kline(
        self,
        symbol: str,
        timeframe: str,
        limit: int,
        before_time: Optional[int] = None,
        after_time: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        self._last_failure = None
        sym = canonical_in_symbol(symbol)
        if not sym:
            return []
        if timeframe not in _KITE_INTERVALS:
            logger.warning("INStock: unsupported timeframe %s", timeframe)
            return []

        klines: List[Dict[str, Any]] = []
        api = self._kite()
        if api is not None:
            try:
                klines = self._kite_klines(api, sym, timeframe, limit, before_time, after_time)
            except (KiteApiError, OSError, ValueError) as exc:
                self._handle_kite_error(api, exc, sym, timeframe)
                klines = []
        if not klines:
            klines = self._yahoo_klines(sym, timeframe, limit, before_time, after_time)

        if timeframe in ("4H", "1W") and klines:
            klines = resample_in_session(sorted(klines, key=lambda row: row["time"]), timeframe)
        klines = self.filter_and_limit(klines, limit, before_time, after_time, truncate=(after_time is None))
        self.log_result(sym, klines, timeframe)
        return klines

    def get_ticker(self, symbol: str) -> Dict[str, Any]:
        sym = canonical_in_symbol(symbol)
        if not sym:
            return {"last": 0, "symbol": symbol}
        return self.get_tickers([sym]).get(sym) or {"last": 0, "symbol": sym}

    def get_tickers(self, symbols: List[str]) -> Dict[str, Dict[str, Any]]:
        requested = {symbol: canonical_in_symbol(symbol) for symbol in symbols if symbol}
        now = time.monotonic()
        with self._quote_lock:
            cached = {
                key: dict(value) for key, (expires, value) in self._quote_cache.items() if expires > now
            }
        missing = [sym for sym in dict.fromkeys(requested.values()) if sym and sym not in cached]
        if missing:
            api = self._kite()
            if api is not None:
                keys = {kite_instrument_key(sym): sym for sym in missing}
                try:
                    payload = api.quote(keys.keys())
                except (KiteApiError, OSError, ValueError) as exc:
                    self._handle_kite_error(api, exc, ",".join(missing[:5]))
                    payload = {}
                fetched_at = time.monotonic()
                with self._quote_lock:
                    for key, sym in keys.items():
                        raw = payload.get(key)
                        if not isinstance(raw, dict):
                            continue
                        ticker = self._ticker_from_quote(sym, raw)
                        cached[sym] = ticker
                        if ticker["last"] > 0 and ticker["quote_time"] > 0:
                            self._quote_cache[sym] = (fetched_at + _QUOTE_CACHE_TTL_SEC, dict(ticker))
        return {
            original: dict(cached.get(sym) or {"last": 0, "symbol": sym or original})
            for original, sym in requested.items()
        }

    @staticmethod
    def _ticker_from_quote(symbol: str, raw: Dict[str, Any]) -> Dict[str, Any]:
        def number(value: Any) -> float:
            try:
                return float(value or 0)
            except (TypeError, ValueError):
                return 0.0

        ohlc = raw.get("ohlc") if isinstance(raw.get("ohlc"), dict) else {}
        last = number(raw.get("last_price"))
        prev_close = number(ohlc.get("close"))
        change = round(last - prev_close, 4) if last and prev_close else number(raw.get("net_change"))
        observed = _kite_time(raw.get("last_trade_time")) or _kite_time(raw.get("timestamp")) or 0
        depth = raw.get("depth") if isinstance(raw.get("depth"), dict) else {}
        best_bid = (depth.get("buy") or [{}])[0] if isinstance(depth.get("buy"), list) else {}
        best_ask = (depth.get("sell") or [{}])[0] if isinstance(depth.get("sell"), list) else {}
        return {
            "last": last,
            "quote_time": float(observed),
            "quote_source": "kite:quote",
            "change": change,
            "changePercent": round(change / prev_close * 100, 2) if prev_close else 0.0,
            "high": number(ohlc.get("high")),
            "low": number(ohlc.get("low")),
            "open": number(ohlc.get("open")),
            "previousClose": prev_close,
            "volume": number(raw.get("volume")),
            "bid": number(best_bid.get("price")) if isinstance(best_bid, dict) else 0.0,
            "ask": number(best_ask.get("price")) if isinstance(best_ask, dict) else 0.0,
            "symbol": symbol,
        }
