"""Dedicated entry point for the Futures-only application.

Run with: python futures_main.py
The legacy combined application remains untouched until the migration is verified.
"""
from app.factory import create_app
from config import (
    Settings, get_setting, get_futures_paper_config,
    get_futures_order_flow_units_config, get_futures_session_config,
    get_futures_market_data_config,
)

app = create_app(runtime_options={
    "finam_token": get_setting("FINAM_TOKEN", ""),
    "finam_demo": Settings.FINAM_DEMO,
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
