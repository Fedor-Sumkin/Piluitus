"""Dedicated entry point for the Futures-only application.

Run with: python futures_main.py
The legacy combined application remains untouched until the migration is verified.
"""
import logging
from pathlib import Path

from monitoring.futures_logging import (
    FuturesOperationalFilter as _FuturesOperationalFilter,
    build_futures_file_handlers,
)
from monitoring.futures_server import run_futures_uvicorn


def _configure_futures_logging() -> None:
    log_dir = Path(__file__).resolve().parent / "logs" / "futures"
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
    except OSError:
        log_dir = None

    root = logging.getLogger()
    root.setLevel(logging.WARNING)
    for logger_name in (
        "Piluitus.FuturesApp", "Piluitus.FuturesDiagnostics",
        "Piluitus.FinamGateway", "uvicorn.error"
    ):
        logging.getLogger(logger_name).setLevel(logging.INFO)
    for logger_name in (
        "httpx", "httpcore", "uvicorn.access", "websockets", "grpc", "grpc.aio",
        "FinamCore", "Piluitus.Market",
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
            text_handler, jsonl_handler = build_futures_file_handlers(log_dir)
            for handler in (text_handler, jsonl_handler):
                handler._piluitus_futures_handler = True
                root.addHandler(handler)
        except OSError:
            root.warning("Futures file logging is unavailable; console logging remains active.")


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
    run_futures_uvicorn(
        app,
        host=Settings.APP_HOST,
        port=Settings.APP_PORT,
    )
