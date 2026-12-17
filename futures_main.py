"""Dedicated entry point for the Futures-only application.

Run with: python futures_main.py
The legacy combined application remains untouched until the migration is verified.
"""
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path


class _FuturesOperationalFilter(logging.Filter):
    """Allow warnings/errors plus INFO from Futures runtime lifecycle components."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.WARNING:
            return True
        return record.name.startswith((
            "Piluitus.FuturesApp", "Piluitus.FuturesDiagnostics", "uvicorn.error"
        ))


def _configure_futures_logging() -> None:
    log_dir = Path(__file__).resolve().parent / "logs" / "futures"
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
    except OSError:
        log_dir = None

    root = logging.getLogger()
    root.setLevel(logging.WARNING)
    for logger_name in (
        "Piluitus.FuturesApp", "Piluitus.FuturesDiagnostics", "uvicorn.error"
    ):
        logging.getLogger(logger_name).setLevel(logging.INFO)
    for logger_name in (
        "httpx", "httpcore", "uvicorn.access", "websockets", "grpc", "grpc.aio",
        "FinamCore", "Piluitus.FinamGateway", "Piluitus.Market",
        "Piluitus.MarketDataManager", "Piluitus.ExecutionLayer",
    ):
        logging.getLogger(logger_name).setLevel(logging.WARNING)
    if any(getattr(handler, "_piluitus_futures_handler", False) for handler in root.handlers):
        return

    formatter = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    stream = logging.StreamHandler()
    stream.addFilter(_FuturesOperationalFilter())
    stream.setFormatter(formatter)
    stream._piluitus_futures_handler = True
    root.addHandler(stream)

    if log_dir is not None:
        try:
            rotating = RotatingFileHandler(
                log_dir / "futures.log",
                maxBytes=5 * 1024 * 1024,
                backupCount=2,
                encoding="utf-8",
            )
            rotating.addFilter(_FuturesOperationalFilter())
            rotating.setFormatter(formatter)
            rotating._piluitus_futures_handler = True
            root.addHandler(rotating)
        except OSError:
            root.warning("Futures rotating log file is unavailable; console logging remains active.")


_configure_futures_logging()

from app.factory import create_app
from config import (
    Settings, get_setting, get_futures_finam_demo, get_futures_paper_config,
    get_futures_order_flow_units_config, get_futures_session_config,
    get_futures_market_data_config,
)

app = create_app(runtime_options={
    "finam_token": get_setting("FINAM_TOKEN", ""),
    "finam_demo": get_futures_finam_demo(),
    "order_flow_units": get_futures_order_flow_units_config(),
    "allowed_mics": tuple(get_futures_paper_config().get("allowed_mics", ["RTSX"])),
    "paper_config": get_futures_paper_config(),
    "session_calendars": get_futures_session_config(),
    "market_data_config": get_futures_market_data_config(),
})


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host=Settings.APP_HOST,
        port=Settings.APP_PORT,
        reload=False,
        log_config=None,
    )
