"""Reviewed MOEX contract constants for the initial supported instruments.

Only values published in official MOEX contract-parameter pages are listed.
Unknown symbols deliberately return no reference and remain non-tradable until
their monetary tick value is sourced and verified.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any


_REFERENCES: dict[str, dict[str, Any]] = {
    "SI": {
        "price_tick": Decimal("1"),
        "tick_value": Decimal("1"),
        "contract_size": Decimal("1000"),
        "is_perpetual": False,
        "source": "MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
    },
    "CNY": {
        "price_tick": Decimal("0.0005"),
        "tick_value": Decimal("5"),
        "contract_size": Decimal("10000"),
        "is_perpetual": False,
        "source": "MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
    },
    "CR": {
        "price_tick": Decimal("0.0005"),
        "tick_value": Decimal("5"),
        "contract_size": Decimal("10000"),
        "is_perpetual": False,
        "source": "MOEX_OFFICIAL_FX_FUTURES_PARAMETERS",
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
    """Return exact reviewed family parameters; never guess for other contracts."""
    code = str(symbol or "").strip().upper().split("@", 1)[0]
    family = code.split("-", 1)[0]
    record = _REFERENCES.get(code) or _REFERENCES.get(family)
    return dict(record) if record is not None else None
