"""Move non-secret .env values into config/settings.json without losing local settings.

Run once from the repository root:
    python tools/migrate_env_to_config.py

The original .env is backed up before it is rewritten.
"""
from __future__ import annotations

import json
import re
import shutil
from datetime import datetime
from pathlib import Path

from dotenv import dotenv_values


ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
SETTINGS_FILE = ROOT / "config" / "settings.json"
LOCAL_SETTINGS_FILE = ROOT / "config" / "settings.local.json"
LOCAL_ONLY_KEYS = {"FINAM_ACCOUNT_ID", "FINAM_CLIENT_ID", "FINAM_USER", "TG_USER_ID", "PILUITUS_PROJECT_ROOT", "PILUITUS_LOG_DIR"}
SECRET_NAME = re.compile(r"(?:^|_)(?:TOKEN|PASSWORD|SECRET|API_KEY|PRIVATE_KEY|CLIENT_SECRET)(?:_|$)", re.I)
ENV_ASSIGNMENT = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=")


def main() -> int:
    if not ENV_FILE.exists():
        raise SystemExit("Локальный .env не найден; сначала создайте его из .env.example.")

    parsed = dotenv_values(ENV_FILE)
    existing = {}
    if SETTINGS_FILE.exists():
        with SETTINGS_FILE.open("r", encoding="utf-8") as stream:
            existing = json.load(stream)
    if not isinstance(existing, dict):
        raise SystemExit("config/settings.json должен содержать JSON-объект.")

    local_values = {}
    if LOCAL_SETTINGS_FILE.exists():
        with LOCAL_SETTINGS_FILE.open("r", encoding="utf-8") as stream:
            local_values = json.load(stream)
    if not isinstance(local_values, dict):
        raise SystemExit("config/settings.local.json должен содержать JSON-объект.")

    # Clean machine-specific values already present in an older tracked settings file.
    for key in tuple(existing):
        if key in LOCAL_ONLY_KEYS:
            local_values.setdefault(key, existing.pop(key))

    moved = 0
    moved_local = 0
    for key, value in parsed.items():
        if not key or SECRET_NAME.search(key) or value is None:
            continue
        if key in LOCAL_ONLY_KEYS:
            local_values[key] = str(value)
            moved_local += 1
        else:
            existing[key] = str(value)
            moved += 1

    SETTINGS_FILE.parent.mkdir(parents=True, exist_ok=True)
    backup = ENV_FILE.with_name(
        f".env.backup.{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    )
    shutil.copy2(ENV_FILE, backup)

    secret_lines = []
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        match = ENV_ASSIGNMENT.match(line)
        if match and SECRET_NAME.search(match.group(1)):
            secret_lines.append(line)

    SETTINGS_FILE.write_text(
        json.dumps(existing, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    ENV_FILE.write_text(
        "# Credentials only. Non-secret settings were moved to config/settings.json.\n"
        "# Original file backup: " + backup.name + "\n"
        + ("\n".join(secret_lines) + "\n" if secret_lines else ""),
        encoding="utf-8",
    )
    print(f"Перенесено общих параметров: {moved}")
    print(f"Перенесено локальных идентификаторов/путей: {moved_local}")
    print(f"Резервная копия: {backup.name}")
    print("Секреты оставлены в .env; значения секретов не выводились.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
