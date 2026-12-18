"""Reviewed MOEX contract constants for explicitly supported instruments.

Only exchange-published values are included. Unknown symbols intentionally
remain without a monetary tick value and cannot pass PAPER readiness.
"""
from __future__ import annotations

import re
from decimal import Decimal
from typing import Any


_REFERENCES: dict[str, dict[str, Any]] = {
    # Standard quarterly currency futures.
    "SI": {
        "price_tick": Decimal("1"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("1000"),
        "lot_volume": 1000,
        "is_perpetual": False,
        "source": "MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
    },
    "EU": {
        "price_tick": Decimal("1"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("1000"),
        "lot_volume": 1000,
        "is_perpetual": False,
        "source": "MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
    },
    "CR": {
        "price_tick": Decimal("0.001"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("1000"),
        "lot_volume": 1000,
        "is_perpetual": False,
        "source": "MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
    },
    # Perpetual currency futures: there is no expiry / last-trading date.
    "CNYRUBF": {
        "price_tick": Decimal("0.001"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("1000"),
        "is_perpetual": True,
        "source": "MOEX_OFFICIAL_PERPETUAL_FX_FUTURES_PARAMETERS",
    },
    "EURRUBF": {
        "price_tick": Decimal("0.01"),
        "tick_value": Decimal("10"),
        "contract_size": Decimal("1000"),
        "is_perpetual": True,
        "source": "MOEX_OFFICIAL_PERPETUAL_FX_FUTURES_PARAMETERS",
    },
    "USDRUBF": {
        "price_tick": Decimal("0.01"),
        "tick_value": Decimal("10"),
        "contract_size": Decimal("1000"),
        "is_perpetual": True,
        "source": "MOEX_OFFICIAL_PERPETUAL_FX_FUTURES_PARAMETERS",
    },
    "SBERF": {
        "price_tick": Decimal("0.01"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("100"),
        "is_perpetual": True,
        "source": "MOEX_OFFICIAL_PERPETUAL_EQUITY_FUTURES_PARAMETERS",
    },
    "GAZPF": {
        "price_tick": Decimal("0.01"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("100"),
        "is_perpetual": True,
        "source": "MOEX_OFFICIAL_PERPETUAL_EQUITY_FUTURES_PARAMETERS",
    },
    "IMOEXF": {
        "price_tick": Decimal("0.5"),
        "tick_value": Decimal("5"),
        "contract_size": Decimal("10"),
        "is_perpetual": True,
        "source": "MOEX_OFFICIAL_PERPETUAL_INDEX_FUTURES_PARAMETERS",
    },
}


def get_moex_contract_reference(symbol: str) -> dict[str, Any] | None:
    """Return exact or verified contract-family parameters; never guess."""
    code = str(symbol or "").strip().upper().split("@", 1)[0]
    if not code:
        return None

    # Exact references are important for perpetual instruments, whose codes
    # are not a standard futures root + month + year.
    record = _REFERENCES.get(code)
    if record is not None:
        return dict(record)

    # Legacy / descriptive identifiers such as SI-3.27.
    family = code.split("-", 1)[0]
    record = _REFERENCES.get(family)
    if record is not None:
        return dict(record)

    # Finam's actual RTSX futures identifiers use exchange month codes,
    # for example SIH7, EUZ6 and CRZ6.
    match = re.fullmatch(r"([A-Z]+?)[FGHJKMNQUVXZ]\d{1,2}", code)
    if match:
        record = _REFERENCES.get(match.group(1))
        if record is not None:
            return dict(record)
    return None
