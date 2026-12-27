"""Indian equity identity helpers.

Canonical INStock symbols are the plain NSE tradingsymbol (``RELIANCE``) or the
BSE tradingsymbol with a ``.BO`` suffix (``RELIANCE.BO``). Accepted aliases:
``RELIANCE.NS``, ``NSE:RELIANCE``, ``BSE:RELIANCE``, and an ``INSTOCK:`` prefix.
Indices keep their Kite names, e.g. ``NIFTY 50``.
"""
from __future__ import annotations

import re
from typing import Tuple

# NSE/BSE tradingsymbols use letters, digits, '&', '-', '_' and, for indices, spaces.
_SYMBOL_RE = re.compile(r"^[A-Z0-9&][A-Z0-9&\-_ ]{0,39}$")


def parse_in_symbol(symbol: object) -> Tuple[str, str]:
    """Return (exchange, tradingsymbol), or ("", "") when the input is invalid."""
    value = re.sub(r"\s+", " ", str(symbol or "").strip().upper())
    if value.startswith("INSTOCK:"):
        value = value[len("INSTOCK:"):]
    exchange = "NSE"
    for prefix, venue in (("NSE:", "NSE"), ("BSE:", "BSE")):
        if value.startswith(prefix):
            exchange, value = venue, value[len(prefix):]
            break
    else:
        if value.endswith(".NS"):
            value = value[:-3]
        elif value.endswith(".BO"):
            exchange, value = "BSE", value[:-3]
    value = value.strip()
    if not _SYMBOL_RE.match(value):
        return "", ""
    return exchange, value


def canonical_in_symbol(symbol: object) -> str:
    exchange, tradingsymbol = parse_in_symbol(symbol)
    if not tradingsymbol:
        return ""
    return f"{tradingsymbol}.BO" if exchange == "BSE" else tradingsymbol


def kite_instrument_key(symbol: object) -> str:
    """``EXCHANGE:TRADINGSYMBOL`` as used by the Kite quote API."""
    exchange, tradingsymbol = parse_in_symbol(symbol)
    return f"{exchange}:{tradingsymbol}" if tradingsymbol else ""


def yahoo_symbol(symbol: object) -> str:
    exchange, tradingsymbol = parse_in_symbol(symbol)
    if not tradingsymbol or " " in tradingsymbol:
        return ""
    return f"{tradingsymbol}.{'BO' if exchange == 'BSE' else 'NS'}"
