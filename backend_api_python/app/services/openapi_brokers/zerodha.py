"""Zerodha Kite Connect broker client for NSE/BSE cash equities.

Only delivery (CNC) orders are supported, so live execution is long-only.
Kite has no client order id; QuantDinger ids are mapped to a deterministic
20-character order ``tag`` that reconciliation can recompute.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR, Decimal
from typing import Any, Callable, Dict, List, Optional, Tuple

import requests

from app.services.kite import instruments
from app.services.kite.api import KITE_API_BASE, KiteApi, KiteApiError, KiteTokenError
from app.services.kite.sessions import KiteApp, invalidate_session, load_session
from app.services.kite.symbols import canonical_in_symbol, parse_in_symbol
from app.utils.broker_order_validation import order_number
from app.utils.logger import get_logger

from .base import BrokerApiError, BrokerOrderResult, _HttpClient, _number

logger = get_logger(__name__)

LOGIN_REQUIRED = "brokerAccounts.zerodha.loginRequired"
PRODUCT = "CNC"
VARIETY = "regular"
_MARKET_TYPES = {"", "instock", "spot", "stock", "equity"}
_FINAL_STATUSES = {"COMPLETE": "filled", "REJECTED": "rejected", "CANCELLED": "cancelled"}


def kite_order_tag(client_order_id: str) -> str:
    """Kite tags are alphanumeric and at most 20 characters."""
    value = str(client_order_id or "").strip()
    if not value:
        return ""
    return "qd" + hashlib.sha256(value.encode("utf-8")).hexdigest()[:18]


def order_status(row: Dict[str, Any]) -> str:
    status = str(row.get("status") or "").strip().upper()
    if status in _FINAL_STATUSES:
        return _FINAL_STATUSES[status]
    if _number(row.get("filled_quantity")) > 0:
        return "partially_filled"
    return "submitted"


def _display_symbol(exchange: str, tradingsymbol: str) -> str:
    prefix = "BSE:" if str(exchange or "").upper() == "BSE" else ""
    return canonical_in_symbol(f"{prefix}{tradingsymbol}")


def _error_text(exc: KiteApiError) -> str:
    detail = f"{exc.error_type}: {exc}" if exc.error_type else str(exc)
    return f"zerodha HTTP {exc.status_code} {detail}" if exc.status_code else f"zerodha {detail}"


@dataclass(frozen=True)
class ZerodhaConfig:
    api_key: str
    api_secret: str = field(repr=False)
    kite_user_id: str = ""
    timeout: int = 15


class ZerodhaClient(_HttpClient):
    exchange_id = "zerodha"

    def __init__(self, config: ZerodhaConfig, *, api: Optional[KiteApi] = None):
        if not str(config.api_key or "").strip() or not str(config.api_secret or "").strip():
            raise ValueError("brokerAccounts.credentialsRequired")
        super().__init__(KITE_API_BASE, config.timeout)
        self.config = config
        self.app = KiteApp(
            api_key=config.api_key.strip(),
            api_secret=config.api_secret.strip(),
            kite_user_id=str(config.kite_user_id or "").strip().upper(),
        )
        self.account_id = self.app.kite_user_id
        self.session_expires_at: Optional[datetime] = None
        self._api = api

    # ------------------------------------------------------------ session
    def _kite(self) -> KiteApi:
        expired = self.session_expires_at is not None and datetime.now(timezone.utc) >= self.session_expires_at
        if self._api is None or expired:
            session = load_session(self.app)
            if session is None:
                self._api = None
                self.connected = False
                raise BrokerApiError(LOGIN_REQUIRED)
            self._api = KiteApi(self.app.api_key, session.access_token, timeout=self.timeout, session=self.session)
            self.session_expires_at = session.expires_at
        return self._api

    def _call(self, fn: Callable[[KiteApi], Any]) -> Any:
        api = self._kite()
        try:
            return fn(api)
        except KiteTokenError as exc:
            invalidate_session(api.api_key, api.access_token)
            self._api = None
            self.connected = False
            raise BrokerApiError(LOGIN_REQUIRED) from exc
        except KiteApiError as exc:
            raise BrokerApiError(_error_text(exc)) from exc
        except requests.RequestException as exc:
            raise BrokerApiError(f"zerodha connection failed: {type(exc).__name__}") from exc

    def connect(self) -> bool:
        profile = self._call(lambda api: api.profile()) or {}
        user_id = str(profile.get("user_id") or "").strip().upper()
        if self.app.kite_user_id and user_id and user_id != self.app.kite_user_id:
            raise BrokerApiError("brokerAccounts.brokerAccountUnavailable")
        self.account_id = user_id or self.account_id
        self.connected = True
        return True

    def get_connection_status(self) -> dict:
        return {
            "connected": self.connected,
            "account_id": self.account_id or None,
            "base_url": self.base_url,
            "paper": False,
            "environment": "live",
            "session_expires_at": self.session_expires_at.isoformat() if self.session_expires_at else None,
        }

    # ------------------------------------------------------------ account
    def get_account_summary(self, **_: Any) -> dict:
        margins = self._call(lambda api: api.margins()) or {}
        equity = margins.get("equity") if isinstance(margins.get("equity"), dict) else {}
        available = equity.get("available") if isinstance(equity.get("available"), dict) else {}
        return {
            "account": self.account_id,
            "currency": "INR",
            "equity": equity.get("net"),
            "cash": available.get("cash"),
            "buying_power": available.get("live_balance", equity.get("net")),
            "margins": equity,
        }

    def get_positions(self, **_: Any) -> List[dict]:
        holdings = self._call(lambda api: api.holdings())
        positions = self._call(lambda api: api.positions()).get("net") or []
        # Delivery inventory = settled + T1 holdings + today's signed CNC net
        # position (sales against holdings appear there as negative quantity).
        delivery: Dict[Tuple[str, str], Dict[str, Any]] = {}

        def bucket(row: Dict[str, Any]) -> Dict[str, Any]:
            key = (str(row.get("exchange") or "").upper(), str(row.get("tradingsymbol") or "").upper())
            return delivery.setdefault(key, {
                "quantity": 0.0, "cost": 0.0, "cost_qty": 0.0, "last_price": 0.0, "pnl": 0.0, "isin": "",
            })

        for row in holdings:
            item = bucket(row)
            qty = _number(row.get("quantity")) + _number(row.get("t1_quantity"))
            item["quantity"] += qty
            item["cost"] += qty * _number(row.get("average_price"))
            item["cost_qty"] += qty
            item["last_price"] = _number(row.get("last_price")) or item["last_price"]
            item["pnl"] += _number(row.get("pnl"))
            item["isin"] = str(row.get("isin") or item["isin"])
        rows: List[dict] = []
        for row in positions:
            product = str(row.get("product") or "").upper()
            qty = _number(row.get("quantity"))
            if product == PRODUCT:
                item = bucket(row)
                item["quantity"] += qty
                if qty > 0:
                    item["cost"] += qty * _number(row.get("average_price"))
                    item["cost_qty"] += qty
                item["last_price"] = _number(row.get("last_price")) or item["last_price"]
                item["pnl"] += _number(row.get("pnl"))
                continue
            if abs(qty) <= 0:
                continue
            rows.append(self._position_row(
                str(row.get("exchange") or ""), str(row.get("tradingsymbol") or ""), qty,
                _number(row.get("average_price")), _number(row.get("last_price")), _number(row.get("pnl")), product,
            ))
        for (exchange, tradingsymbol), item in delivery.items():
            if abs(item["quantity"]) <= 0:
                continue
            avg = item["cost"] / item["cost_qty"] if item["cost_qty"] > 0 else 0.0
            row = self._position_row(exchange, tradingsymbol, item["quantity"], avg, item["last_price"], item["pnl"], PRODUCT)
            row["isin"] = item["isin"]
            rows.append(row)
        return rows

    @staticmethod
    def _position_row(exchange: str, tradingsymbol: str, qty: float, avg: float, last: float,
                      pnl: float, product: str) -> dict:
        return {
            "symbol": _display_symbol(exchange, tradingsymbol),
            "exchange": exchange.upper(),
            "tradingsymbol": tradingsymbol.upper(),
            "product": product,
            "side": "short" if qty < 0 else "long",
            "quantity": qty,
            "avg_entry_price": avg,
            "current_price": last,
            "market_value": qty * last,
            "unrealized_pnl": pnl,
            "currency": "INR",
        }

    # ------------------------------------------------------------- orders
    @staticmethod
    def _normalize_order(row: Dict[str, Any]) -> dict:
        order_type = str(row.get("order_type") or "").upper()
        return {
            **row,
            "id": str(row.get("order_id") or ""),
            "order_id": str(row.get("order_id") or ""),
            "symbol": _display_symbol(str(row.get("exchange") or ""), str(row.get("tradingsymbol") or "")),
            "side": str(row.get("transaction_type") or "").lower(),
            "order_type": order_type.lower(),
            "status": order_status(row),
            "broker_status": row.get("status"),
            "quantity": _number(row.get("quantity")),
            "filled_qty": _number(row.get("filled_quantity")),
            "filled_avg_price": _number(row.get("average_price")),
            "limit_price": _number(row.get("price")) if order_type == "LIMIT" else None,
            "submitted_at": row.get("order_timestamp"),
            "currency": "INR",
        }

    def get_orders(self, status: str = "all", limit: int = 100, symbol: str = "", **_: Any) -> List[dict]:
        rows = [self._normalize_order(row) for row in self._call(lambda api: api.orders())]
        rows.reverse()
        requested = str(status or "all").strip().lower()
        if requested in ("open", "pending"):
            rows = [row for row in rows if row["status"] in ("submitted", "partially_filled")]
        elif requested in ("filled", "completed"):
            rows = [row for row in rows if row["status"] == "filled"]
        elif requested in ("closed",):
            rows = [row for row in rows if row["status"] not in ("submitted", "partially_filled")]
        if symbol:
            wanted = canonical_in_symbol(symbol)
            rows = [row for row in rows if row["symbol"] == wanted]
        return rows[:min(max(int(limit), 1), 500)]

    def _result(self, row: Dict[str, Any], client_order_id: str = "") -> BrokerOrderResult:
        normalized = self._normalize_order(row)
        raw = {
            **row,
            "client_order_id": client_order_id or None,
            "broker_order_id": normalized["order_id"],
            "fee_status": "pending",
        }
        return BrokerOrderResult(
            True,
            order_id=normalized["order_id"],
            filled=normalized["filled_qty"],
            avg_price=normalized["filled_avg_price"],
            status=normalized["status"],
            message=str(row.get("status_message") or ""),
            raw=raw,
        )

    def get_order_status(self, order_id: str) -> BrokerOrderResult:
        history = self._call(lambda api: api.order_history(str(order_id)))
        if not history:
            raise BrokerApiError("brokerAccounts.orderUnavailable")
        return self._result(history[-1])

    def get_order_status_by_client_id(self, client_order_id: str) -> BrokerOrderResult:
        tag = kite_order_tag(client_order_id)
        if not tag:
            raise BrokerApiError("brokerAccounts.orderUnavailable")
        matches = [
            row for row in self._call(lambda api: api.orders())
            if str(row.get("tag") or "") == tag or tag in (row.get("tags") or [])
        ]
        if not matches:
            raise BrokerApiError("brokerAccounts.orderUnavailable")
        if len(matches) > 1:
            logger.warning("Multiple Kite orders share tag %s; using the first", tag)
        return self._result(matches[0], client_order_id=str(client_order_id))

    def normalize_strategy_quantity(self, symbol: str, quantity: float) -> float:
        whole = Decimal(str(quantity)).to_integral_value(rounding=ROUND_DOWN)
        if whole <= 0:
            raise ValueError("brokerAccounts.forthright.belowBoardLot")
        return float(whole)

    def _instrument(self, symbol: str) -> instruments.KiteInstrument:
        exchange, tradingsymbol = parse_in_symbol(symbol)
        if not tradingsymbol:
            raise ValueError("brokerAccounts.invalidOrder")
        found = self._call(lambda api: instruments.lookup(api, exchange, tradingsymbol))
        if found is None:
            raise BrokerApiError("brokerAccounts.zerodha.instrumentUnavailable")
        if found.segment == "INDICES" or found.instrument_type != "EQ":
            raise BrokerApiError("brokerAccounts.zerodha.inStocksOnly")
        return found

    @staticmethod
    def _tick_price(price: float, tick: float, side: str) -> float:
        tick_dec = Decimal(str(tick or 0.05))
        rounding = ROUND_FLOOR if side == "BUY" else ROUND_CEILING
        steps = (Decimal(str(price)) / tick_dec).to_integral_value(rounding=rounding)
        return float(steps * tick_dec)

    def _place_order(self, *, symbol: str, side: str, quantity: float, order_type: str, price: float = 0.0,
                     market_type: str = "INStock", client_order_id: str = "", **kwargs: Any) -> BrokerOrderResult:
        from app.services.quick_trade.protection_policy import validate_manual_protection

        quantity = order_number(quantity)
        if not float(quantity).is_integer():
            raise ValueError("brokerAccounts.invalidOrder")
        protection = validate_manual_protection(
            {**kwargs, "order_type": order_type}, exchange_id=self.exchange_id, market_type=market_type,
        )
        if any(protection.values()):
            raise ValueError("quickTrade.protection.unsupported")
        if str(market_type or "").strip().lower() not in _MARKET_TYPES:
            raise BrokerApiError("brokerAccounts.zerodha.inStocksOnly")
        action = str(side or "").strip().upper()
        if action not in ("BUY", "SELL"):
            raise ValueError("brokerAccounts.invalidOrder")
        instrument = self._instrument(symbol)
        params: Dict[str, Any] = {
            "exchange": instrument.exchange,
            "tradingsymbol": instrument.tradingsymbol,
            "transaction_type": action,
            "quantity": int(quantity),
            "product": PRODUCT,
            "validity": "DAY",
        }
        if order_type == "limit":
            limit_price = self._tick_price(order_number(price), instrument.tick_size, action)
            if limit_price <= 0:
                raise ValueError("brokerAccounts.invalidLimitPrice")
            params.update(order_type="LIMIT", price=limit_price)
        else:
            # Exchanges reject unprotected market orders; -1 applies Kite's automatic band.
            params.update(order_type="MARKET", market_protection=-1)
        tag = kite_order_tag(client_order_id)
        if tag:
            params["tag"] = tag
        api = self._kite()
        try:
            order_id = api.place_order(VARIETY, params)
        except KiteTokenError as exc:
            invalidate_session(api.api_key, api.access_token)
            self._api = None
            self.connected = False
            raise BrokerApiError(LOGIN_REQUIRED) from exc
        except KiteApiError as exc:
            raise BrokerApiError(_error_text(exc)) from exc
        except requests.RequestException as exc:
            # The request may have reached Kite; reconcile by tag instead of resubmitting.
            raise BrokerApiError(f"zerodha execution status unknown: {type(exc).__name__}") from exc
        raw = {
            **params,
            "order_id": order_id,
            "client_order_id": client_order_id or None,
            "broker_order_id": order_id,
            "fee_status": "pending",
        }
        return BrokerOrderResult(True, order_id=order_id, status="submitted",
                                 message="brokerAccounts.orderPlaced", raw=raw)

    def place_market_order(self, *, symbol: str, side: str, quantity: float = 0.0, size: float = 0.0,
                           market_type: str = "INStock", client_order_id: str = "", **kwargs: Any) -> BrokerOrderResult:
        return self._place_order(symbol=symbol, side=side, quantity=quantity or size, order_type="market",
                                 market_type=market_type, client_order_id=client_order_id, **kwargs)

    def place_limit_order(self, *, symbol: str, side: str, quantity: float = 0.0, size: float = 0.0,
                          price: float, market_type: str = "INStock", client_order_id: str = "",
                          **kwargs: Any) -> BrokerOrderResult:
        return self._place_order(symbol=symbol, side=side, quantity=quantity or size, order_type="limit",
                                 price=price, market_type=market_type, client_order_id=client_order_id, **kwargs)

    def cancel_order(self, order_id: str, **_: Any) -> bool:
        self._call(lambda api: api.cancel_order(VARIETY, str(order_id)))
        return True
