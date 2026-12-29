from __future__ import annotations

import math
import os
import tomllib
from pathlib import Path
from dotenv import load_dotenv

# --------------------------------------------------------------
# 1️⃣  Загрузка .env (если файл существует рядом с проектом)
# --------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
ENV_PATH = BASE_DIR / ".env"
load_dotenv(dotenv_path=ENV_PATH)   # .env содержит только секреты.

SETTINGS_PATH = BASE_DIR / "settings.toml"
with SETTINGS_PATH.open("rb") as _settings_stream:
    _SETTINGS_RAW = tomllib.load(_settings_stream)
_PARAMETERS = _SETTINGS_RAW.get("parameters", {})
if not isinstance(_PARAMETERS, dict):
    raise ValueError("settings.toml [parameters] must be a TOML table")


_SECRET_ENV_NAMES = frozenset({
    "REDIS_PASSWORD",
    "FINAM_TOKEN",
    "FINAM_ACCOUNT_ID",
    "FINAM_CLIENT_ID",
    "FINAM_USER",
    "FINAM_PASSWORD",
    "TG_BOT_TOKEN",
    "TELEGRAM_BOT_TOKEN",
    "PILUITUS_GITHUB_TOKEN",
})


def get_parameter(name: str, default: object = None) -> object:
    """Read a non-secret runtime parameter from settings.toml only."""
    return _PARAMETERS.get(name, default)


def get_secret(name: str, default: str = "") -> str:
    """Read one explicitly allowlisted credential from the local environment."""
    if name not in _SECRET_ENV_NAMES:
        raise ValueError(f"{name!r} is not an allowlisted secret environment key")
    value = os.getenv(name)
    return value if value is not None else default


def _setting_bool(name: str, default: bool = False) -> bool:
    value = get_parameter(name, default)
    if not isinstance(value, bool):
        raise ValueError(f"settings.toml parameter {name} must be a boolean")
    return value


def _setting_int(name: str, default: int) -> int:
    value = get_parameter(name, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"settings.toml parameter {name} must be an integer")
    return value


def _setting_float(name: str, default: float) -> float:
    value = get_parameter(name, default)
    if isinstance(value, bool):
        raise ValueError(f"settings.toml parameter {name} must be numeric")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"settings.toml parameter {name} must be numeric") from exc
    if not math.isfinite(number):
        raise ValueError(f"settings.toml parameter {name} must be finite")
    return number

def resolve_paper_book_size_unit(requested_unit: object, evidence_source: object) -> str:
    """Fail closed unless a supported external source accompanies an explicit unit."""
    requested = str(requested_unit or "unknown").strip().lower()
    evidence = str(evidence_source or "").strip().upper()
    # Finam support explicitly confirmed that MOEX ORDER_BOOK sizes are
    # exchange lots. Treat a legacy "unknown"/blank unit as auto in that case;
    # an explicit DISABLED evidence marker remains fail-closed.
    if evidence == "DISABLED":
        return "unknown"
    if requested in {"lots", "unknown", "auto", ""} and evidence == "FINAM_SUPPORT":
        return "lots"
    if requested == "lots" and evidence in {"BROKER_EXPORT", "CONTROLLED_RECONCILIATION"}:
        return "lots"
    if requested == "shares" and evidence in {
        "BROKER_EXPORT", "CONTROLLED_RECONCILIATION"
    }:
        return "shares"
    return "unknown"


PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT = "FINAM_SUPPORT"


def _parse_start_capital(raw: object, variable_name: str) -> float:
    """Parse a positive finite deposit and report the exact invalid setting."""
    try:
        value = float(str(raw).strip())
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(
            f"Некорректное значение {variable_name}={raw!r}: ожидалось положительное "
            "число без букв и обозначений валюты. Проверьте строку в локальном .env."
        ) from exc
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(
            f"Некорректное значение {variable_name}={raw!r}: стартовый капитал "
            "должен быть положительным конечным числом."
        )
    return value


def _resolve_trade_deposit(
    canonical_raw: str | None,
    legacy_raw: str | None,
    default: float = 40000.0,
) -> tuple[float, str]:
    """Resolve one authoritative start-capital value and reject invalid/conflicting aliases."""
    canonical = str(canonical_raw).strip() if canonical_raw is not None else ""
    legacy = str(legacy_raw).strip() if legacy_raw is not None else ""

    canonical_value = (
        _parse_start_capital(canonical, "TRADE_DEPOSIT") if canonical else None
    )
    legacy_value = (
        _parse_start_capital(legacy, "TRADING_DEPOSIT") if legacy else None
    )
    if (
        canonical_value is not None and legacy_value is not None
        and abs(canonical_value - legacy_value) > 0.01
    ):
        raise ValueError(
            "Конфликт стартового капитала: TRADE_DEPOSIT и TRADING_DEPOSIT "
            "заданы разными значениями. Оставьте одно значение или синхронизируйте оба."
        )
    if canonical_value is not None:
        return canonical_value, "TRADE_DEPOSIT"
    if legacy_value is not None:
        return legacy_value, "TRADING_DEPOSIT (legacy)"
    return _parse_start_capital(default, "default"), "default"



# --------------------------------------------------------------
#  Справочники инструментов проекта (единая точка настройки)
#  Обновляйте эти таблицы здесь, не в бизнес-модулях.
# --------------------------------------------------------------
TICKERS_TO_TRADE: list[str] = [
    "SBER", "SBERP", "GAZP", "LKOH", "NVTK", "YDEX", "ROSN", "VTBR", "AFLT", "MAGN",
    "CHMF", "NLMK", "MOEX", "ALRS", "MTSS", "MGNT", "TATN", "SNGS", "SNGSP", "PLZL",
    "HYDR", "FEES", "CBOM", "IRAO", "PHOR", "PIKK", "TRNFP", "TATNP", "AFKS", "RUAL",
    "GCHE", "LSRG", "SMLT", "MSNG", "BANEP", "BSPB", "RENI", "UPRO", "SOFL", "POSI",
    "RNFT", "UWGN", "VKCO", "HEAD", "OZON", "APRI", "MVID", "LENT", "OKEY", "AGRO",
    "MDMG", "WUSH", "CARM", "LEAS", "DELI", "SVCB", "SFIN", "MTLR", "MTLRP", "RASP",
    "FESH", "NMTP", "FLOT", "GECO", "ABIO", "BLNG", "DVEC", "ELFV", "ENPG", "GTRK",
    "IRKT", "KAZT", "KAZTP", "KBSB", "KROT", "MAGE", "MAGEP", "MGTS", "MGTSP", "NKHP",
    "NKNC", "NKNCP", "TGKA", "TGKB", "TGKBP", "TTLK", "VJGZ", "VJGZP"
]

LOT_SIZES: dict[str, int] = {
    # --- Крупнейшие "голубые фишки" и тяжеловесы индекса ---
    "SBER": 10, "SBERP": 10, "GAZP": 10, "LKOH": 1, "NVTK": 1, 
    "YDEX": 1, "ROSN": 10, "VTBR": 10000, "AFLT": 10, "MAGN": 10,
    "CHMF": 1, "NLMK": 10, "MOEX": 10, "ALRS": 10, "MTSS": 10, 
    "MGNT": 1, "TATN": 1, "TATNP": 1, "SNGS": 100, "SNGSP": 100, 
    "PLZL": 1, "PHOR": 1, "AFKS": 100, "RUAL": 10,

    # --- Энергетика, металлы и ритейл ---
    "HYDR": 1000, "FEES": 10000, "CBOM": 100, "IRAO": 100, 
    "PIKK": 1, "TRNFP": 1, "GCHE": 1, "LSRG": 1, "SMLT": 1, 
    "MSNG": 1000, "BANEP": 1, "BSPB": 10, "RENI": 10, "UPRO": 100, 
    "SOFL": 10, "POSI": 1, "RNFT": 1, "UWGN": 10, "VKCO": 1, 
    "HEAD": 1, "OZON": 1, "APRI": 10, "MVID": 10, "LENT": 1, 
    "OKEY": 10, "AGRO": 1, "MDMG": 1, "WUSH": 1, "CARM": 100, 
    "LEAS": 1, "DELI": 1, "SVCB": 10, "SFIN": 1, "MTLR": 1, 
    "MTLRP": 1, "RASP": 1, "FLOT": 10, "GECO": 10, "ABIO": 10,

    # --- Транспорт, порты и региональные дочки (Эшелоны) ---
    "FESH": 10, "NMTP": 100, "BLNG": 10, "DVEC": 100, "ELFV": 1000, 
    "ENPG": 1, "GTRK": 10, "IRKT": 10, "KAZT": 10, "KAZTP": 10, 
    "KBSB": 1, "KROT": 1, "MAGE": 1, "MAGEP": 1, "MGTS": 1, 
    "MGTSP": 1, "NKHP": 1, "NKNC": 10, "NKNCP": 10, "TGKA": 10000, 
    "TGKB": 100000, "TGKBP": 100000, "TTLK": 10, "VJGZ": 100, "VJGZP": 100
}

# Static MOEX lot-size reference. Retained for legacy/accounting fallback only.
# New order sizing uses the account-specific Finam trade_lot_size map below.
# In PAPER mode this map is populated from public exchange lot_size metadata.
# In LIVE mode it contains account-specific Finam trade_lot_size values.
FINAM_TRADE_LOT_SIZES: dict[str, int] = {}

# Runtime Finam instrument metadata populated during startup.
# price_tick = min_step / 10**decimals; lot_size is shares per exchange lot.
ASSET_METADATA: dict[str, dict[str, object]] = {}

# Canonical runtime mode comes from the committed/local TOML configuration.
PAPER_TRADING = _setting_bool("PAPER_TRADING", True)
PAPER_DIAGNOSTIC_MODE = _setting_bool("PAPER_DIAGNOSTIC_MODE", False)
if PAPER_DIAGNOSTIC_MODE and not PAPER_TRADING:
    raise ValueError("PAPER_DIAGNOSTIC_MODE requires PAPER_TRADING=true")

PROJECT_ROOT = Path(str(get_parameter("PROJECT_ROOT", "."))).expanduser()
if not PROJECT_ROOT.is_absolute():
    PROJECT_ROOT = BASE_DIR / PROJECT_ROOT
PROJECT_ROOT = PROJECT_ROOT.resolve()
LOG_REDACT_TELEGRAM_ID = _setting_bool("LOG_REDACT_TELEGRAM_ID", True)
LOG_REDACT_PROJECT_PATH = _setting_bool("LOG_REDACT_PROJECT_PATH", True)


# --------------------------------------------------------------
# 2️⃣  Класс‑контейнер с параметрами (все публичные атрибуты!)
# --------------------------------------------------------------
class Settings:
    PAPER_TRADING = PAPER_TRADING
    PAPER_DIAGNOSTIC_MODE = PAPER_DIAGNOSTIC_MODE
    APP_HOST = str(get_parameter("APP_HOST", "0.0.0.0"))
    APP_PORT = _setting_int("APP_PORT", 5813)
    RELOAD = _setting_bool("APP_RELOAD", False)
    REDIS_HOST = str(get_parameter("REDIS_HOST", "localhost"))
    REDIS_PORT = _setting_int("REDIS_PORT", 6379)
    REDIS_DB = _setting_int("REDIS_DB", 0)
    REDIS_PASSWORD = get_secret("REDIS_PASSWORD")
    MAX_SPREAD_TO_ATR_RATIO = min(2.0, max(0.05, _setting_float("MAX_SPREAD_TO_ATR_RATIO", 0.50)))
    PAPER_BOOK_SIZE_UNIT_EVIDENCE = str(get_parameter("PAPER_BOOK_SIZE_UNIT_EVIDENCE", PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT)).strip().upper()
    PAPER_BOOK_SIZE_UNIT = resolve_paper_book_size_unit(get_parameter("PAPER_BOOK_SIZE_UNIT", "lots"), PAPER_BOOK_SIZE_UNIT_EVIDENCE)
    PAPER_MAX_BOOK_PARTICIPATION_PCT = _setting_float("PAPER_MAX_BOOK_PARTICIPATION_PCT", 10.0)
    PAPER_ALLOW_BBO_PARTIAL_EXIT_ASSUMPTION = _setting_bool("PAPER_ALLOW_BBO_PARTIAL_EXIT_ASSUMPTION", False)
    PAPER_COMMISSION_PCT = min(1.0, max(0.0, _setting_float("PAPER_COMMISSION_PCT", 0.0354)))
    PAPER_SLIPPAGE_BPS = min(100.0, max(0.0, _setting_float("PAPER_SLIPPAGE_BPS", 0.0)))
    PAPER_BREAKEVEN_ENABLED = _setting_bool("PAPER_BREAKEVEN_ENABLED", True)
    PAPER_BREAKEVEN_ARM_R = min(3.0, max(0.75, _setting_float("PAPER_BREAKEVEN_ARM_R", 0.75)))
    PAPER_BREAKEVEN_ARM_BUFFER_R = min(0.50, max(0.0, _setting_float("PAPER_BREAKEVEN_ARM_BUFFER_R", 0.05)))
    PAPER_TRAILING_ENABLED = _setting_bool("PAPER_TRAILING_ENABLED", True)
    PAPER_TRAILING_ARM_R = min(5.0, max(0.5, _setting_float("PAPER_TRAILING_ARM_R", 1.5)))
    PAPER_TRAILING_DISTANCE_R = min(2.0, max(0.25, _setting_float("PAPER_TRAILING_DISTANCE_R", 0.75)))
    PAPER_EXIT_STALL_ALERT_SEC = min(300.0, max(2.0, _setting_float("PAPER_EXIT_STALL_ALERT_SEC", 10.0)))
    PAPER_EXIT_STALL_LOG_INTERVAL_SEC = min(300.0, max(5.0, _setting_float("PAPER_EXIT_STALL_LOG_INTERVAL_SEC", 30.0)))
    PAPER_SIGNAL_EXIT_ENABLED = _setting_bool("PAPER_SIGNAL_EXIT_ENABLED", True)
    PAPER_SIGNAL_EXIT_MIN_MOMENTUM_PCT = min(1.0, max(0.001, _setting_float("PAPER_SIGNAL_EXIT_MIN_MOMENTUM_PCT", 0.02)))
    PAPER_SIGNAL_EXIT_MIN_FLOW_IMBALANCE = min(0.9, max(0.05, _setting_float("PAPER_SIGNAL_EXIT_MIN_FLOW_IMBALANCE", 0.15)))
    PAPER_SIGNAL_EXIT_MIN_QUEUE_IMBALANCE = min(0.9, max(0.05, _setting_float("PAPER_SIGNAL_EXIT_MIN_QUEUE_IMBALANCE", 0.10)))
    PAPER_SIGNAL_EXIT_CONFIRMATIONS = min(5, max(2, _setting_int("PAPER_SIGNAL_EXIT_CONFIRMATIONS", 2)))
    PAPER_EXIT_METRICS_MAX_AGE_SEC = min(15.0, max(1.0, _setting_float("PAPER_EXIT_METRICS_MAX_AGE_SEC", 5.0)))
    PAPER_PARTIAL_PROFIT_ENABLED = _setting_bool("PAPER_PARTIAL_PROFIT_ENABLED", True)
    PAPER_PARTIAL_PROFIT_ARM_R = min(5.0, max(0.5, _setting_float("PAPER_PARTIAL_PROFIT_ARM_R", 0.5)))
    PAPER_PARTIAL_PROFIT_FRACTION = min(0.9, max(0.1, _setting_float("PAPER_PARTIAL_PROFIT_FRACTION", 0.50)))
    ENTRY_HARD_CUTOFF_MSK = str(get_parameter("ENTRY_HARD_CUTOFF_MSK", "22:00")).strip()
    FINAM_TOKEN = get_secret("FINAM_TOKEN")
    FINAM_ACCOUNT_ID = get_secret("FINAM_ACCOUNT_ID")
    FINAM_CLIENT_ID = get_secret("FINAM_CLIENT_ID")
    FINAM_USER = get_secret("FINAM_USER")
    FINAM_PASSWORD = get_secret("FINAM_PASSWORD")
    FINAM_DEMO = _setting_bool("FINAM_DEMO", True)
    TG_BOT_TOKEN = get_secret("TG_BOT_TOKEN") or get_secret("TELEGRAM_BOT_TOKEN")
    TG_USER_ID = _setting_int("TG_USER_ID", 0)
    DAILY_LOSS_LIMIT_PCT = _setting_float("DAILY_LOSS_LIMIT_PCT", 0.015)
    MAX_RISK_PCT = _setting_float("MAX_RISK_PCT", 0.005)
    MAX_GROSS_EXPOSURE_PCT = min(_setting_float("MAX_GROSS_EXPOSURE_PCT", 0.10), 0.15)
    MAX_SINGLE_POSITION_PCT = min(_setting_float("MAX_SINGLE_POSITION_PCT", 0.03), 0.03)
    MAX_OPEN_STOP_RISK_PCT = min(_setting_float("MAX_OPEN_STOP_RISK_PCT", 0.01), 0.05)
    DRAWDOWN_WARNING_PCT = min(_setting_float("DRAWDOWN_WARNING_PCT", 0.03), 0.50)
    MAX_DRAWDOWN_PCT = min(_setting_float("MAX_DRAWDOWN_PCT", 0.05), 0.50)
    LOSS_STREAK_3_PAUSE_SEC = max(0, _setting_int("LOSS_STREAK_3_PAUSE_SEC", 600))
    PAPER_LOSS_STREAK_3_PAUSE_SEC = max(60, _setting_int("PAPER_LOSS_STREAK_3_PAUSE_SEC", 60))
    LOSS_STREAK_5_PAUSE_SEC = max(0, _setting_int("LOSS_STREAK_5_PAUSE_SEC", 1800))
    LOSS_STREAK_HARD_STOP = max(3, min(20, _setting_int("LOSS_STREAK_HARD_STOP", 5)))
    ATR_MULTIPLIER = _setting_float("ATR_MULTIPLIER", 1.5)
    TRADE_DEPOSIT = _setting_float("TRADE_DEPOSIT", 40000.0)
    TRADE_DEPOSIT_SOURCE = "settings.toml"
    LOG_LEVEL = str(get_parameter("LOG_LEVEL", "INFO")).upper()
    LOG_DIR = str(get_parameter("LOG_DIR", "logs"))
    LOG_FSYNC_INTERVAL_SECONDS = _setting_float("LOG_FSYNC_INTERVAL_SECONDS", 1.0)
    LOG_DEDUP_INTERVAL_SECONDS = max(0.0, _setting_float("LOG_DEDUP_INTERVAL_SECONDS", 15.0))
    LOG_ERROR_DEDUP_INTERVAL_SECONDS = max(0.0, _setting_float("LOG_ERROR_DEDUP_INTERVAL_SECONDS", 60.0))
    LOG_STATUS_SAMPLE_INTERVAL_SECONDS = max(0.0, _setting_float("LOG_STATUS_SAMPLE_INTERVAL_SECONDS", 60.0))
    LOG_MARKET_SUMMARY_INTERVAL_SECONDS = max(0.0, _setting_float("LOG_MARKET_SUMMARY_INTERVAL_SECONDS", 300.0))

