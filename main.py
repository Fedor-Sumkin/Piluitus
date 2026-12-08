"""Compatibility entry point for the isolated Futures application.

Use `python futures_main.py` as the canonical command. This module remains
for tooling and launch scripts that historically invoke `python main.py`.
"""
from futures_main import app


if __name__ == "__main__":
    import uvicorn

    from config import Settings

    uvicorn.run(
        app,
        host=Settings.APP_HOST,
        port=Settings.APP_PORT,
        reload=False,
        log_config=None,
        workers=1,
    )
