"""
Unified asynchronous Redis manager for the Piluitus v3.0 project.

* Один singleton‑клиент `RedisClient` (реальный Redis или аварийный in‑memory‑мок с дисковым AOF‑бэкапом).
* Публичный класс `DBManager` сохраняет прежний API, которым пользуются
  остальные модули проекта.
* Добавлен метод get_all_daily_trades для сквозного риск-аудита просадки.
"""

from __future__ import annotations

import json
import logging
import os
import asyncio
import fnmatch
import math
import tempfile
from datetime import datetime
from typing import Any, List, Optional, Union, cast

import redis.asyncio as redis                     # pip install redis‑asyncio
from redis.exceptions import WatchError
from config import PROJECT_ROOT, Settings       # единый корень проекта и настройки
from strategy.paper_session_audit import audit_paper_session

log = logging.getLogger(__name__)   # под именем "Piluitus.DBManager"
AOF_FILE = str(PROJECT_ROOT / "piluitus_fallback_aof.jsonl")


def _positive_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) and number > 0.0 else None


def _positive_integer(value: Any) -> int | None:
    """Return a lossless positive integer, rejecting booleans and fractions."""
    number = _positive_number(value)
    if number is None or not number.is_integer():
        return None
    return int(number)


def _strict_integer(value: Any) -> int | None:
    """Return an exact JSON integer; reject booleans, strings, and fractions."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _same_paper_trade_identity(existing: dict, incoming: dict) -> bool:
    """Compare immutable identity fields while allowing mutable OPEN/CLOSED fields to differ."""
    if str(existing.get("id") or "").strip() != str(incoming.get("id") or "").strip():
        return False
    if str(existing.get("ticker") or "").strip().upper() != str(incoming.get("ticker") or "").strip().upper():
        return False
    if str(existing.get("side") or "").strip().upper() != str(incoming.get("side") or "").strip().upper():
        return False
    for row in (existing, incoming):
        mode = str(row.get("mode") or "").strip().upper()
        if mode and mode != "PAPER":
            return False
    # Entry price is immutable. If both versions carry it, it must agree.
    if existing.get("entry_price") is not None and incoming.get("entry_price") is not None:
        try:
            if not math.isclose(
                float(existing["entry_price"]), float(incoming["entry_price"]),
                rel_tol=1e-10, abs_tol=1e-10,
            ):
                return False
        except (TypeError, ValueError, OverflowError):
            return False
    # Only immutable original-size fields are compared: live volume/lots may
    # legitimately change after partial PAPER fills before the final close.
    for field in ("original_volume", "original_lots"):
        left, right = existing.get(field), incoming.get(field)
        if left is None or right is None:
            continue
        try:
            if not math.isclose(float(left), float(right), rel_tol=1e-10, abs_tol=1e-10):
                return False
        except (TypeError, ValueError, OverflowError):
            return False
    return True


def _validate_paper_close_transition(existing: Any, incoming: dict) -> str:
    """Return transition kind or reject a different trade/close for the same ID."""
    if not isinstance(existing, dict):
        raise ValueError("Existing PAPER trade record is not a JSON object")
    if existing == incoming:
        return "already_closed"
    existing_status = str(existing.get("status") or "").strip().upper()
    incoming_status = str(incoming.get("status") or "").strip().upper()
    if (
        existing_status == "OPEN"
        and incoming_status == "CLOSED"
        and _same_paper_trade_identity(existing, incoming)
    ):
        return "open_to_closed"
    raise ValueError("Conflicting PAPER close already exists for this trade ID")


# ----------------------------------------------------------------------
# 1️⃣  In‑memory fallback‑клиент с персистентным AOF-дисковым бэкапом
# ----------------------------------------------------------------------
class _InMemory:
    """
    Самый лёгкий in‑memory‑мок, имитирующий методы redis‑клиента.
    Защищен от потери данных при рестарте через механизм локального AOF-логирования.
    """
    def __init__(self, aof_path: str = AOF_FILE) -> None:
        self._store: dict[str, Any] = {}
        self.aof_path = aof_path
        self._lock = asyncio.Lock()
        self._load_error: str | None = None
        self._load_from_aof()

    def _load_from_aof(self) -> None:
        """Синхронная загрузка состояния из файла при старте объекта."""
        if not os.path.exists(self.aof_path):
            return
        try:
            log.info("💾 _InMemory: Восстановление состояния из локального бэкапа %s...", self.aof_path)
            with open(self.aof_path, "r", encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    event = json.loads(line)
                    if not isinstance(event, dict):
                        raise ValueError("AOF event is not a JSON object")
                    cmd = event.get("cmd")
                    key = event.get("key")
                    val = event.get("val")

                    if cmd != "clear_trades" and (not isinstance(key, str) or not key):
                        raise ValueError("AOF event has no valid key")
                    if cmd == "set":
                        if not isinstance(val, str):
                            raise ValueError("AOF set event has invalid value")
                        self._store[key] = val
                    elif cmd == "del":
                        self._store.pop(key, None)
                    elif cmd == "del_many":
                        keys = event.get("keys")
                        if (
                            not isinstance(keys, list)
                            or not all(isinstance(item, str) and item for item in keys)
                        ):
                            raise ValueError("AOF del_many event has invalid keys")
                        for item in keys:
                            self._store.pop(item, None)
                    elif cmd == "lpush":
                        if not isinstance(val, str):
                            raise ValueError("AOF lpush event has invalid value")
                        self._validate_list_target(key)
                        self._store.setdefault(key, [])
                        self._store[key].insert(0, val)
                    elif cmd == "ltrim":
                        start = _strict_integer(event.get("start"))
                        end = _strict_integer(event.get("end"))
                        if start is None or end is None:
                            raise ValueError("AOF ltrim event has invalid bounds")
                        self._validate_list_target(key)
                        lst = self._store.get(key, [])
                        left, right = self._redis_slice_bounds(len(lst), start, end)
                        self._store[key] = lst[left:right]
                    elif cmd == "lpush_trim":
                        list_val = event.get("list_val")
                        limit = _strict_integer(event.get("max_len"))
                        if not isinstance(list_val, str) or limit is None or limit < 1:
                            raise ValueError("AOF lpush_trim event is invalid")
                        self._validate_list_target(key)
                        self._store.setdefault(key, [])
                        self._store[key].insert(0, list_val)
                        self._store[key] = self._store[key][:limit]
                    elif cmd == "lpush_many_trim":
                        list_values = event.get("list_values")
                        limit = _positive_integer(event.get("max_len"))
                        if (
                            not isinstance(list_values, list)
                            or not all(isinstance(item, str) for item in list_values)
                            or not list_values
                            or limit is None
                        ):
                            raise ValueError("AOF lpush_many_trim event is invalid")
                        self._validate_list_target(key)
                        self._store.setdefault(key, [])
                        self._store[key] = (list_values[::-1] + self._store[key])[:limit]
                    elif cmd == "trade_write":
                        list_key = event.get("list_key")
                        list_val = event.get("list_val")
                        limit = _strict_integer(event.get("max_len"))
                        if (
                            not isinstance(list_key, str) or not list_key
                            or not isinstance(list_val, str)
                            or not isinstance(val, str)
                            or list_key == key
                            or limit is None or limit < 1
                        ):
                            raise ValueError("AOF trade_write event is invalid")
                        self._validate_list_target(list_key)
                        self._store[key] = val
                        self._store.setdefault(list_key, [])
                        self._store[list_key].insert(0, list_val)
                        self._store[list_key] = self._store[list_key][:limit]
                    elif cmd == "paper_close_write":
                        list_key = event.get("list_key")
                        history_key = event.get("history_key")
                        list_val = event.get("list_val")
                        closed_limit = _positive_integer(event.get("max_len"))
                        history_limit = _positive_integer(event.get("history_max_len"))
                        if (
                            not isinstance(list_key, str) or not list_key
                            or not isinstance(history_key, str) or not history_key
                            or not isinstance(list_val, str) or not isinstance(val, str)
                            or len({key, list_key, history_key}) != 3
                            or closed_limit is None or history_limit is None
                        ):
                            raise ValueError("AOF paper_close_write event is invalid")
                        self._validate_list_target(list_key)
                        self._validate_list_target(history_key)
                        idempotent = event.get("idempotent", False)
                        if not isinstance(idempotent, bool):
                            raise ValueError("AOF paper_close_write idempotent flag is invalid")
                        if idempotent and key in self._store:
                            try:
                                existing_row = json.loads(self._store[key])
                                incoming_row = json.loads(val)
                            except (TypeError, json.JSONDecodeError) as exc:
                                raise ValueError("AOF idempotent PAPER close contains invalid JSON") from exc
                            transition = _validate_paper_close_transition(existing_row, incoming_row)
                            if transition == "already_closed":
                                continue
                        self._store[key] = val
                        self._store.setdefault(list_key, [])
                        self._store[list_key].insert(0, list_val)
                        self._store[list_key] = self._store[list_key][:closed_limit]
                        self._store.setdefault(history_key, [])
                        self._store[history_key].insert(0, list_val)
                        self._store[history_key] = self._store[history_key][:history_limit]
                    elif cmd == "clear_trades":
                        keys_to_del = [k for k in list(self._store.keys()) if k.startswith("piluitus:trade:")]
                        for k in keys_to_del:
                            del self._store[k]
                        self._store.pop("piluitus:active_orders", None)
                    else:
                        raise ValueError(f"Unknown AOF command: {cmd!r}")
            log.info("✅ _InMemory: Стейт успешно восстановлен. Ключей в ОЗУ: %d", len(self._store))
        except Exception as e:
            self._load_error = f"{type(e).__name__}: {e}"
            self._store.clear()
            log.critical("❌ _InMemory: AOF повреждён; хранилище закрыто для записи/чтения: %s", self._load_error)

    def _ensure_healthy(self) -> None:
        if self._load_error:
            raise RuntimeError(
                "Fallback AOF is unreadable; storage is fail-closed: "
                f"{self._load_error}"
            )

    @staticmethod
    def _validate_key(key: str) -> None:
        if not isinstance(key, str) or not key:
            raise ValueError("key must be a non-empty string")

    @staticmethod
    def _validate_string_value(value: str, field: str = "value") -> None:
        if not isinstance(value, str):
            raise ValueError(f"{field} must be a string")

    def _validate_list_target(self, key: str) -> None:
        current = self._store.get(key)
        if current is not None and not isinstance(current, list):
            raise TypeError(f"WRONGTYPE key {key!r} does not contain a list")

    def _sync_write_aof(self, event: dict) -> None:
        """Append and fsync one journal event; persistence errors must propagate."""
        parent = os.path.dirname(os.path.abspath(self.aof_path))
        os.makedirs(parent, exist_ok=True)
        with open(self.aof_path, "a", encoding="utf-8") as stream:
            stream.write(json.dumps(event, ensure_ascii=False, allow_nan=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    async def _append_aof_locked(self, event: dict) -> None:
        self._ensure_healthy()
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._sync_write_aof, event)

    async def _append_aof(self, event: dict) -> None:
        """Append under the same lock used by state mutations and compaction."""
        async with self._lock:
            await self._append_aof_locked(event)

    def _sync_compact_aof(self, snapshot: dict[str, Any]) -> None:
        """Atomically rewrite fallback AOF and durably publish the replacement."""
        # Validate the complete snapshot before creating or replacing the journal.
        # A compacted file must always be replayable by the strict AOF loader.
        if not isinstance(snapshot, dict):
            raise ValueError("AOF snapshot must be a dictionary")
        for key, value in snapshot.items():
            self._validate_key(key)
            if isinstance(value, list):
                if not all(isinstance(item, str) for item in value):
                    raise ValueError(f"AOF snapshot list {key!r} contains a non-string value")
            elif not isinstance(value, str):
                raise ValueError(f"AOF snapshot scalar {key!r} is not a string")

        parent = os.path.dirname(os.path.abspath(self.aof_path))
        os.makedirs(parent, exist_ok=True)
        prefix = f".{os.path.basename(self.aof_path)}."
        descriptor, temporary_path = tempfile.mkstemp(
            prefix=prefix, suffix=".tmp", dir=parent,
        )
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
                for key, value in snapshot.items():
                    if isinstance(value, list):
                        # Replay LPUSH from oldest to newest to preserve current list order.
                        for item in reversed(value):
                            event = {"cmd": "lpush", "key": key, "val": item}
                            stream.write(json.dumps(
                                event, ensure_ascii=False, allow_nan=False,
                            ) + "\n")
                    else:
                        event = {"cmd": "set", "key": key, "val": value}
                        stream.write(json.dumps(
                            event, ensure_ascii=False, allow_nan=False,
                        ) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary_path, self.aof_path)
            # On POSIX, syncing the containing directory makes the rename durable
            # across a sudden power loss. Windows does not support directory fsync.
            if os.name != "nt":
                directory_fd = os.open(parent, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        finally:
            if os.path.exists(temporary_path):
                try:
                    os.remove(temporary_path)
                except OSError:
                    pass

    async def compact_aof(self) -> None:
        """Remove obsolete fallback-AOF history while preserving the current keyspace."""
        async with self._lock:
            self._ensure_healthy()
            snapshot = {key: list(value) if isinstance(value, list) else value for key, value in self._store.items()}
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, self._sync_compact_aof, snapshot)
    # ---------- базовые операции ----------
    async def set(self, key: str, value: str, ex: Optional[int] = None, **_: Any) -> bool:
        self._validate_key(key)
        self._validate_string_value(value)
        async with self._lock:
            await self._append_aof_locked({"cmd": "set", "key": key, "val": value})
            self._store[key] = value
        return True

    async def get(self, key: str, **_: Any) -> Optional[str]:
        self._validate_key(key)
        async with self._lock:
            self._ensure_healthy()
            val = self._store.get(key)
            if isinstance(val, list):
                raise TypeError(f"WRONGTYPE key {key!r} contains a list, not a string")
            return val

    async def delete(self, *keys: str) -> int:
        normalized = list(dict.fromkeys(str(key) for key in keys))
        if not normalized:
            return 0
        async with self._lock:
            self._ensure_healthy()
            existing = [key for key in normalized if key in self._store]
            if not existing:
                return 0
            await self._append_aof_locked({"cmd": "del_many", "keys": existing, "key": "__delete__"})
            for key in existing:
                self._store.pop(key, None)
            return len(existing)

    # ---------- list‑ops ----------
    async def lpush(self, key: str, value: str) -> int:
        self._validate_key(key)
        self._validate_string_value(value)
        async with self._lock:
            self._validate_list_target(key)
            await self._append_aof_locked({"cmd": "lpush", "key": key, "val": value})
            self._store.setdefault(key, [])
            lst: List[str] = cast(List[str], self._store[key])
            lst.insert(0, value)
            return len(lst)

    async def lpush_trim(self, key: str, value: str, max_len: int) -> int:
        self._validate_key(key)
        self._validate_string_value(value)
        exact_limit = _strict_integer(max_len)
        if exact_limit is None:
            raise ValueError("max_len must be an integer")
        limit = max(1, exact_limit)
        async with self._lock:
            self._validate_list_target(key)
            await self._append_aof_locked({
                "cmd": "lpush_trim", "key": key, "list_val": value, "max_len": limit,
            })
            self._store.setdefault(key, [])
            lst: List[str] = cast(List[str], self._store[key])
            lst.insert(0, value)
            del lst[limit:]
            return len(lst)

    async def lpush_many_trim(self, key: str, values: list[str], max_len: int) -> int:
        """Atomically prepend a batch and trim it as one durable AOF event."""
        self._validate_key(key)
        if not isinstance(values, list) or not values or not all(isinstance(item, str) for item in values):
            raise ValueError("A non-empty list of string values is required")
        normalized_values = list(values)
        limit = _positive_integer(max_len)
        if limit is None:
            raise ValueError("max_len must be a positive integer")
        async with self._lock:
            self._validate_list_target(key)
            await self._append_aof_locked({
                "cmd": "lpush_many_trim", "key": key,
                "list_values": normalized_values, "max_len": limit,
            })
            self._store.setdefault(key, [])
            lst: List[str] = cast(List[str], self._store[key])
            lst[0:0] = normalized_values[::-1]
            del lst[limit:]
            return len(lst)

    async def set_and_lpush_trim(
        self, key: str, value: str, list_key: str, list_value: str, max_len: int
    ) -> None:
        self._validate_key(key)
        self._validate_string_value(value)
        self._validate_key(list_key)
        self._validate_string_value(list_value, "list_value")
        if key == list_key:
            raise ValueError("trade key and active-order list key must differ")
        exact_limit = _strict_integer(max_len)
        if exact_limit is None:
            raise ValueError("max_len must be an integer")
        limit = max(1, exact_limit)
        async with self._lock:
            self._validate_list_target(list_key)
            await self._append_aof_locked({
                "cmd": "trade_write", "key": key, "val": value,
                "list_key": list_key, "list_val": list_value, "max_len": limit,
            })
            self._store[key] = value
            self._store.setdefault(list_key, [])
            rows: List[str] = cast(List[str], self._store[list_key])
            rows.insert(0, list_value)
            del rows[limit:]

    async def set_and_two_lpush_trim(
        self, key: str, value: str, list_key: str, history_key: str,
        list_value: str, max_len: int, history_max_len: int,
    ) -> None:
        self._validate_key(key)
        self._validate_string_value(value)
        self._validate_key(list_key)
        self._validate_key(history_key)
        self._validate_string_value(list_value, "list_value")
        if len({key, list_key, history_key}) != 3:
            raise ValueError("trade and closed-trade list keys must be distinct")
        closed_limit = _positive_integer(max_len)
        history_limit = _positive_integer(history_max_len)
        if closed_limit is None or history_limit is None:
            raise ValueError("paper close list limits must be positive integers")
        async with self._lock:
            self._ensure_healthy()
            self._validate_list_target(list_key)
            self._validate_list_target(history_key)
            existing = self._store.get(key)
            if existing is not None:
                try:
                    existing_row = json.loads(existing)
                    incoming_row = json.loads(value)
                except (TypeError, json.JSONDecodeError) as exc:
                    raise ValueError("Existing PAPER trade record is not valid JSON") from exc
                transition = _validate_paper_close_transition(existing_row, incoming_row)
                if transition == "already_closed":
                    return
            await self._append_aof_locked({
                "cmd": "paper_close_write", "key": key, "val": value,
                "list_key": list_key, "history_key": history_key,
                "list_val": list_value, "max_len": closed_limit,
                "history_max_len": history_limit, "idempotent": True,
            })
            self._store[key] = value
            for target, limit in ((list_key, closed_limit), (history_key, history_limit)):
                self._store.setdefault(target, [])
                rows: List[str] = cast(List[str], self._store[target])
                rows.insert(0, list_value)
                del rows[limit:]

    @staticmethod
    def _redis_slice_bounds(length: int, start: int, end: int) -> tuple[int, int]:
        """Convert Redis inclusive/negative list indexes to Python slice bounds."""
        normalized_start = start if start >= 0 else max(0, length + start)
        if end == -1:
            normalized_end = length
        elif end < -1:
            normalized_end = max(0, length + end + 1)
        else:
            normalized_end = min(length, end + 1)
        return min(max(normalized_start, 0), length), min(max(normalized_end, 0), length)

    async def ltrim(self, key: str, start: int, end: int) -> None:
        self._validate_key(key)
        exact_start = _strict_integer(start)
        exact_end = _strict_integer(end)
        if exact_start is None or exact_end is None:
            raise ValueError("ltrim bounds must be integers")
        async with self._lock:
            self._ensure_healthy()
            self._validate_list_target(key)
            lst = cast(List[Any], self._store.get(key, []))
            left, right = self._redis_slice_bounds(len(lst), exact_start, exact_end)
            trimmed = lst[left:right]
            await self._append_aof_locked({"cmd": "ltrim", "key": key, "start": exact_start, "end": exact_end})
            self._store[key] = trimmed

    async def lrange(self, key: str, start: int, end: int) -> List[str]:
        self._validate_key(key)
        exact_start = _strict_integer(start)
        exact_end = _strict_integer(end)
        if exact_start is None or exact_end is None:
            raise ValueError("lrange bounds must be integers")
        async with self._lock:
            self._ensure_healthy()
            current = self._store.get(key)
            if current is not None and not isinstance(current, list):
                raise TypeError(f"WRONGTYPE key {key!r} does not contain a list")
            lst = cast(List[Any], current if current is not None else [])
            left, right = self._redis_slice_bounds(len(lst), exact_start, exact_end)
            return [str(item) for item in lst[left:right]]

    # ---------- scan ----------
    async def scan(
        self,
        cursor: int = 0,
        match: Optional[str] = None,
        count: int = 100,
    ) -> tuple[int, list[bytes]]:
        async with self._lock:
            self._ensure_healthy()
            keys = list(self._store.keys())
            if match:
                keys = [k for k in keys if fnmatch.fnmatch(k, match)]
            byte_keys = [k.encode() for k in keys]
            return 0, byte_keys

    # ---------- ping ----------
    async def ping(self) -> bool:
        self._ensure_healthy()
        return True


# ----------------------------------------------------------------------
# 2️⃣  Redis‑клиент‑обёртка (singleton + fallback)
# ----------------------------------------------------------------------
class RedisClient:
    """
    Singleton async Redis client.
    При первой попытке соединения, если реальный Redis недоступен,
    автоматически переключается на _InMemory‑мок.
    """
    _instance: Union[redis.Redis, _InMemory, None] = None
    _connect_lock: asyncio.Lock | None = None

    @classmethod
    async def get_client(cls) -> Union[redis.Redis, _InMemory]:
        """Return one process-wide Redis-compatible client, even during concurrent startup."""
        if cls._instance is not None:
            return cast(Union[redis.Redis, _InMemory], cls._instance)
        if cls._connect_lock is None:
            cls._connect_lock = asyncio.Lock()
        async with cls._connect_lock:
            if cls._instance is None:
                client = None
                try:
                    log.info(
                        "🔌 Попытка подключения к Redis %s:%s",
                        Settings.REDIS_HOST,
                        Settings.REDIS_PORT,
                    )
                    client = redis.Redis(
                        host=Settings.REDIS_HOST,
                        port=Settings.REDIS_PORT,
                        db=Settings.REDIS_DB,
                        password=Settings.REDIS_PASSWORD,
                        decode_responses=True,
                    )
                    await client.ping()
                    cls._instance = client
                    log.info("✅ Redis‑соединение успешно установлено")
                except Exception as exc:
                    if client is not None:
                        try:
                            await client.aclose()
                        except Exception:
                            pass
                    log.error("❌ Не удалось подключиться к Redis: %s", exc)
                    cls._instance = _InMemory()
                    log.warning(
                        "🚧 Запущен fallback‑Redis (in‑memory с персистентным AOF-файлом). "
                        "Торговые операции будут доступны только при исправном AOF."
                    )
        return cast(Union[redis.Redis, _InMemory], cls._instance)

    # ---------------- 3️⃣ Универсальные CRUD‑утилиты ----------------
    @classmethod
    async def set_json(cls, key: str, value: Any, ttl: Optional[int] = None) -> None:
        client = await cls.get_client()
        payload = json.dumps(value, ensure_ascii=False, allow_nan=False)
        await client.set(key, payload, ex=ttl)
        log.debug("🔑 set_json %s (ttl=%s)", key, ttl)

    @classmethod
    async def write_trade(
        cls,
        order_id: str,
        trade_dict: dict,
        max_len: int = 500,
        *,
        client: Union[redis.Redis, _InMemory, None] = None,
    ) -> None:
        """Persist the authoritative trade key and its bounded index atomically."""
        if client is None:
            client = await cls.get_client()
        trade_key = f"piluitus:trade:{order_id}"
        trade_payload = json.dumps(trade_dict, ensure_ascii=False, allow_nan=False)
        index_payload = json.dumps(
            {"id": order_id, "data": trade_dict}, ensure_ascii=False, allow_nan=False
        )
        exact_limit = _strict_integer(max_len)
        if exact_limit is None:
            raise ValueError("max_len must be an integer")
        limit = max(1, exact_limit)
        if isinstance(client, _InMemory):
            await client.set_and_lpush_trim(
                trade_key, trade_payload, "piluitus:active_orders", index_payload, limit
            )
            return
        pipeline = client.pipeline(transaction=True)
        pipeline.set(trade_key, trade_payload)
        pipeline.lpush("piluitus:active_orders", index_payload)
        pipeline.ltrim("piluitus:active_orders", 0, limit - 1)
        await pipeline.execute()

    @classmethod
    async def get_json(cls, key: str) -> Optional[Any]:
        client = await cls.get_client()
        raw = await client.get(key)
        if raw is None:
            log.debug("🔎 get_json %s → miss", key)
            return None
        try:
            data = json.loads(raw)
            log.debug("🔎 get_json %s → hit", key)
            return data
        except json.JSONDecodeError:
            log.error("❌ JSON‑decode error for key %s", key)
            return None

    @classmethod
    async def push_to_list(cls, key: str, item: Any, max_len: int = 500) -> None:
        client = await cls.get_client()
        payload = json.dumps(item, ensure_ascii=False, allow_nan=False)
        exact_limit = _strict_integer(max_len)
        if exact_limit is None:
            raise ValueError("max_len must be an integer")
        limit = max(1, exact_limit)
        if isinstance(client, _InMemory):
            await client.lpush_trim(key, payload, limit)
        else:
            pipeline = client.pipeline(transaction=True)
            pipeline.lpush(key, payload)
            pipeline.ltrim(key, 0, limit - 1)
            await pipeline.execute()
        log.debug("📥 push_to_list %s (max_len=%d)", key, limit)

    @classmethod
    async def get_list(cls, key: str, start: int = 0, stop: int = -1) -> List[Any]:
        client = await cls.get_client()
        raw_items = await client.lrange(key, start, stop)
        result: List[Any] = []
        for raw in raw_items:
            try:
                result.append(json.loads(raw))
            except json.JSONDecodeError:
                log.error("❌ Corrupt JSON in list %s → %s", key, raw)
        log.debug("📤 get_list %s → %d items", key, len(result))
        return result
# ----------------------------------------------------------------------
# 4️⃣  Публичный API, которым пользуется остальной код (DBManager)
# ----------------------------------------------------------------------
class DBManager:
    """
    Класс‑обёртка, сохраняющий прежний публичный интерфейс проекта.
    Внутри опирается на RedisClient (реальный клиент или fallback‑мок).
    """

    def __init__(self) -> None:
        self._redis: Optional[Union[redis.Redis, _InMemory]] = None
        self._paper_session_lock = asyncio.Lock()

    async def _get_client(self) -> Union[redis.Redis, _InMemory]:
        """Return this manager's connected client, creating the singleton if needed."""
        if self._redis is None:
            self._redis = await RedisClient.get_client()
        return self._redis

    @staticmethod
    def _decode_json_value(raw: Any) -> Any:
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8", errors="replace")
        if not isinstance(raw, str):
            return raw
        try:
            return json.loads(raw)
        except (TypeError, ValueError, json.JSONDecodeError):
            return None

    @staticmethod
    def is_paper_trade(trade: Any, fallback_id: str = "") -> bool:
        """Recognise explicit PAPER records and legacy simulated trade IDs."""
        if not isinstance(trade, dict):
            return str(fallback_id).startswith(("PAPER_", "TRADE_"))
        mode = str(trade.get("mode", "")).strip().upper()
        # An explicit LIVE marker always wins over a legacy ID prefix. This is
        # essential for the cleanup guard: never classify a known LIVE record
        # as PAPER merely because an older order-ID convention was reused.
        if mode == "LIVE":
            return False
        if mode == "PAPER":
            return True
        trade_id = str(trade.get("id") or fallback_id or "").strip()
        return trade_id.startswith(("PAPER_", "TRADE_"))

    async def _scan_matching_keys(self, client: Any, pattern: str) -> list[str]:
        cursor = 0
        found: list[str] = []
        while True:
            cursor, raw_keys = await client.scan(cursor=cursor, match=pattern, count=200)
            for raw_key in raw_keys:
                key = raw_key.decode() if isinstance(raw_key, (bytes, bytearray)) else str(raw_key)
                found.append(key)
            if cursor == 0:
                break
        return found

    async def _read_list_raw(self, client: Any, key: str) -> list[str]:
        rows = await client.lrange(key, 0, -1)
        return [row.decode() if isinstance(row, (bytes, bytearray)) else str(row) for row in rows]

    async def _replace_list_raw(self, client: Any, key: str, rows: list[str]) -> None:
        """Replace a Redis-compatible list while preserving its newest-first order."""
        await client.delete(key)
        for row in reversed(rows):
            await client.lpush(key, row)

    async def get_paper_session_snapshot(self) -> dict:
        """Return a read-only inventory of persisted PAPER/LIVE session records."""
        client = await self._get_client()
        trade_keys = await self._scan_matching_keys(client, "piluitus:trade:*")
        paper_trades: list[dict] = []
        live_trade_count = 0
        other_trade_count = 0
        for key in trade_keys:
            raw = await client.get(key)
            if raw is None:
                continue
            trade = self._decode_json_value(raw)
            if not isinstance(trade, dict):
                log.critical(
                    "❌ Некорректная запись в PAPER/LIVE inventory (%s); snapshot aborted",
                    key,
                )
                raise RuntimeError(f"Некорректная запись журнала сделок: {key}")
            fallback_id = key.rsplit(":", 1)[-1]
            if self.is_paper_trade(trade, fallback_id):
                if isinstance(trade, dict):
                    row = dict(trade)
                    row.setdefault("id", fallback_id)
                    # Preserve the storage-key identity separately: the embedded
                    # payload ID must never silently override its journal key.
                    row["_journal_key_id"] = fallback_id
                    paper_trades.append(row)
            elif isinstance(trade, dict) and str(trade.get("mode", "")).upper() == "LIVE":
                live_trade_count += 1
            else:
                other_trade_count += 1

        closed_journal_raw = await self._read_list_raw(
            client, "piluitus:paper:closed_trades",
        )
        paper_closed_journal_count = len(closed_journal_raw)
        history_raw = await self._read_list_raw(client, "piluitus:trade_history")
        paper_history_count = 0
        live_history_count = 0
        for raw in history_raw:
            item = self._decode_json_value(raw)
            if self.is_paper_trade(item):
                paper_history_count += 1
            elif isinstance(item, dict) and str(item.get("mode", "")).upper() == "LIVE":
                live_history_count += 1

        paper_active_order_count = 0
        live_active_order_count = 0
        for raw in await self._read_list_raw(client, "piluitus:active_orders"):
            item = self._decode_json_value(raw)
            if isinstance(item, dict):
                nested_raw = item.get("data")
                nested: dict[str, Any] = (
                    nested_raw if isinstance(nested_raw, dict) else item
                )
                fallback_id = str(item.get("id") or "")
                if self.is_paper_trade(nested, fallback_id):
                    paper_active_order_count += 1
                elif str(nested.get("mode", "")).upper() == "LIVE":
                    live_active_order_count += 1

        verdict_keys = await self._scan_matching_keys(client, "piluitus:verdict:execution:*")
        verdict_history = await self._read_list_raw(client, "piluitus:verdicts:history")
        paper_session_audit = audit_paper_session(
            paper_trades, closed_journal_raw, history_raw,
        )
        paper_close_journal_audit = paper_session_audit["close_journal_audit"]
        client_kind = "fallback_aof" if isinstance(client, _InMemory) else "redis_compatible"
        result = {
            "storage_backend": client_kind,
            "aof_path": client.aof_path if isinstance(client, _InMemory) else None,
            "paper_trade_count": len(paper_trades),
            "paper_open_count": sum(1 for row in paper_trades if str(row.get("status", "")).upper() == "OPEN"),
            "paper_stale_count": sum(1 for row in paper_trades if str(row.get("status", "")).upper() == "STALE_REVIEW"),
            "paper_closed_count": sum(1 for row in paper_trades if str(row.get("status", "")).upper() == "CLOSED"),
            "paper_other_count": sum(1 for row in paper_trades if str(row.get("status", "")).upper() not in {"OPEN", "STALE_REVIEW", "CLOSED"}),
            "live_trade_count": live_trade_count,
            "other_trade_count": other_trade_count,
            "paper_history_count": paper_history_count,
            "paper_closed_journal_count": paper_closed_journal_count,
            "paper_close_journal_audit": paper_close_journal_audit,
            "paper_session_audit": paper_session_audit,
            "live_history_count": live_history_count,
            "paper_active_order_count": paper_active_order_count,
            "live_active_order_count": live_active_order_count,
            "verdict_history_count": len(verdict_history),
            "verdict_execution_count": len(verdict_keys),
            "paper_trades": paper_trades,
        }
        return result

    async def clear_paper_session(self, run_id: str | None = None) -> dict:
        """Archive the previous PAPER run, then clear its active state without touching LIVE data."""
        async with self._paper_session_lock:
            client = await self._get_client()
            snapshot = await self.get_paper_session_snapshot()
            if snapshot["live_trade_count"] or snapshot["live_history_count"] or snapshot["live_active_order_count"]:
                raise RuntimeError(
                    "Очистка отменена: в общем хранилище обнаружены LIVE-записи. "
                    "Сначала используйте отдельное хранилище/проверьте LIVE-журнал."
                )

            next_run_id = str(run_id or datetime.now().astimezone().strftime("%Y%m%d-%H%M%S-%f")).strip()
            if not next_run_id or any(
                not (char.isalnum() or char in "-_.") for char in next_run_id
            ):
                raise ValueError("PAPER run_id must contain only letters, digits, dot, dash or underscore")
            previous_active_raw = await client.get("piluitus:paper:session:active")
            previous_active_session = self._decode_json_value(previous_active_raw)
            previous_run_id = (
                str(previous_active_session.get("run_id") or "").strip()
                if isinstance(previous_active_session, dict) else ""
            )
            archive_run_id = previous_run_id or "legacy-pre-session"
            archive_key = f"piluitus:paper:archive:session:{archive_run_id}"
            archive_already_exists = await client.get(archive_key) is not None

            # Preserve a complete, read-only snapshot before deleting anything.
            # The archive is deliberately separate from active journals and is
            # never restored automatically into a later measurement run.
            history_raw = await self._read_list_raw(client, "piluitus:trade_history")
            paper_history_raw = [
                raw for raw in history_raw
                if self.is_paper_trade(self._decode_json_value(raw))
            ]
            active_orders_raw = await self._read_list_raw(client, "piluitus:active_orders")
            paper_active_orders_raw = []
            for raw in active_orders_raw:
                item = self._decode_json_value(raw)
                if isinstance(item, dict):
                    nested = item.get("data") if isinstance(item.get("data"), dict) else item
                    if self.is_paper_trade(nested, str(item.get("id") or "")):
                        paper_active_orders_raw.append(raw)
            closed_journal_raw = await self._read_list_raw(
                client, "piluitus:paper:closed_trades"
            )
            verdict_history_raw = await self._read_list_raw(
                client, "piluitus:verdicts:history"
            )
            verdict_keys = await self._scan_matching_keys(
                client, "piluitus:verdict:execution:*"
            )
            verdict_execution = {
                key: self._decode_json_value(await client.get(key))
                for key in verdict_keys
            }
            risk_keys = [
                "piluitus:risk:persistent_balance",
                "piluitus:risk:balance_state",
                "piluitus:risk:high_water_mark:PAPER",
            ]
            risk_state = {}
            for key in risk_keys:
                raw = await client.get(key)
                if raw is not None:
                    risk_state[key] = self._decode_json_value(raw)
            archive_record = {
                "schema_version": 1,
                "archive_type": "PAPER_RUN",
                "run_id": previous_run_id or None,
                "archive_id": archive_run_id,
                "next_run_id": next_run_id,
                "previous_active_session": previous_active_session,
                "final_status": "ARCHIVED",
                "archived_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "summary": {
                    key: value for key, value in snapshot.items()
                    if key != "paper_trades"
                },
                "paper_trades": snapshot["paper_trades"],
                "paper_trade_history_raw": paper_history_raw,
                "paper_active_orders_raw": paper_active_orders_raw,
                "paper_closed_journal_raw": closed_journal_raw,
                "verdict_history_raw": verdict_history_raw,
                "verdict_execution": verdict_execution,
                "risk_state": risk_state,
            }
            if not archive_already_exists:
                await client.set(
                    archive_key,
                    json.dumps(archive_record, ensure_ascii=False, separators=(",", ":")),
                )

            # Every process start is a new PAPER measurement session. Unresolved
            # positions are archived with their complete original payload before
            # active trade keys are removed. They are NOT synthetically closed and
            # contribute neither realized PnL nor the next session's exposure.
            # Archive keys are deterministic by trade ID, making a retry after a
            # partial reset idempotent (archive write happens before deletion).
            paper_trade_keys: list[str] = []
            archived_open_positions = 0
            archived_stale_positions = 0
            archived_unknown_positions = 0
            archived_at = datetime.now().astimezone().isoformat(timespec="seconds")
            for key in await self._scan_matching_keys(client, "piluitus:trade:*"):
                raw = await client.get(key)
                trade = self._decode_json_value(raw)
                fallback_id = key.rsplit(":", 1)[-1]
                if not self.is_paper_trade(trade, fallback_id):
                    continue
                if not isinstance(trade, dict):
                    raise RuntimeError(
                        f"Невозможно безопасно архивировать PAPER-запись {fallback_id}: некорректный формат."
                    )
                status = str(trade.get("status", "")).strip().upper()
                if status != "CLOSED":
                    archive_record = {
                        "archive_type": "PAPER_SESSION_RESET",
                        "archived_at": archived_at,
                        "trade_id": str(trade.get("id") or fallback_id),
                        "original_status": status or "UNKNOWN",
                        "realized_pnl_created": False,
                        "exit_price_created": False,
                        "reason": (
                            "Previous PAPER session ended by process restart. "
                            "Position was not synthetically closed; full original trade payload retained."
                        ),
                        "trade": trade,
                    }
                    archive_key = f"piluitus:paper:archive:position:{fallback_id}"
                    await client.set(
                        archive_key,
                        json.dumps(archive_record, ensure_ascii=False, separators=(",", ":")),
                    )
                    if status in {"OPEN", "ACTIVE"}:
                        archived_open_positions += 1
                    elif status == "STALE_REVIEW":
                        archived_stale_positions += 1
                    else:
                        archived_unknown_positions += 1
                paper_trade_keys.append(key)
            deleted_trade_keys = await client.delete(*paper_trade_keys) if paper_trade_keys else 0

            history_raw = await self._read_list_raw(client, "piluitus:trade_history")
            kept_history: list[str] = []
            removed_history = 0
            for raw in history_raw:
                if self.is_paper_trade(self._decode_json_value(raw)):
                    removed_history += 1
                else:
                    kept_history.append(raw)
            if removed_history:
                await self._replace_list_raw(client, "piluitus:trade_history", kept_history)

            closed_journal_raw = await self._read_list_raw(
                client, "piluitus:paper:closed_trades"
            )
            deleted_paper_performance_rows = len(closed_journal_raw)
            deleted_paper_performance_keys = await client.delete("piluitus:paper:closed_trades")

            orders_raw = await self._read_list_raw(client, "piluitus:active_orders")
            kept_orders: list[str] = []
            removed_orders = 0
            for raw in orders_raw:
                item = self._decode_json_value(raw)
                if isinstance(item, dict):
                    nested = item.get("data") if isinstance(item.get("data"), dict) else item
                    fallback_id = str(item.get("id") or "")
                    if self.is_paper_trade(nested, fallback_id):
                        # All PAPER orders belong to the previous session. Their
                        # full trade records were archived above; none may remain
                        # visible as an active order in the fresh session.
                        removed_orders += 1
                        continue
                kept_orders.append(raw)
            if removed_orders:
                await self._replace_list_raw(client, "piluitus:active_orders", kept_orders)

            verdict_history_count = len(await self._read_list_raw(client, "piluitus:verdicts:history"))
            verdict_keys = await self._scan_matching_keys(client, "piluitus:verdict:execution:*")
            deleted_verdict_history_keys = await client.delete("piluitus:verdicts:history")
            deleted_verdict_execution_keys = await client.delete(*verdict_keys) if verdict_keys else 0
            risk_keys = [
                "piluitus:risk:persistent_balance",
                "piluitus:risk:balance_state",
                "piluitus:risk:high_water_mark:PAPER",
            ]
            deleted_risk_state_keys = await client.delete(*risk_keys)

            aof_compacted = False
            if isinstance(client, _InMemory):
                await client.compact_aof()
                aof_compacted = True

            result = {
                "deleted_paper_trade_keys": int(deleted_trade_keys),
                "archived_open_paper_positions": archived_open_positions,
                "archived_stale_paper_positions": archived_stale_positions,
                "archived_unknown_paper_positions": archived_unknown_positions,
                "archived_unresolved_paper_positions": (
                    archived_open_positions + archived_stale_positions + archived_unknown_positions
                ),
                "deleted_paper_history_rows": removed_history,
                "deleted_paper_performance_rows": deleted_paper_performance_rows,
                "deleted_paper_performance_keys": int(deleted_paper_performance_keys),
                "deleted_paper_active_order_rows": removed_orders,
                "deleted_verdict_history_rows": verdict_history_count,
                "deleted_verdict_history_keys": int(deleted_verdict_history_keys),
                "deleted_verdict_execution_keys": int(deleted_verdict_execution_keys),
                "deleted_risk_state_keys": int(deleted_risk_state_keys),
                "preserved_non_paper_trade_keys": snapshot["other_trade_count"],
                "preserved_live_trade_keys": snapshot["live_trade_count"],
                "preserved_live_history_rows": snapshot["live_history_count"],
                "preserved_live_active_order_rows": snapshot["live_active_order_count"],
                "storage_backend": snapshot["storage_backend"],
                "aof_path": snapshot["aof_path"],
                "aof_compacted": aof_compacted,
                "archived_run_id": previous_run_id or None,
                "archive_id": archive_run_id,
                "next_run_id": next_run_id,
                "archive_key": archive_key,
                "archive_reused": archive_already_exists,
                "archived_paper_trades": len(snapshot["paper_trades"]),
                "archived_paper_history_rows": len(paper_history_raw),
                "archived_paper_closed_journal_rows": len(closed_journal_raw),
            }
            log.warning("🧹 PAPER test session cleared and previous run archived: %s", result)
            return result

    async def restore_archived_paper_positions(self) -> dict:
        """Restore archived PAPER positions without overwriting conflicting journal rows.

        Archive identity is checked against the archive key, archive metadata and
        embedded trade ID. Duplicate archive identities and pre-existing journal
        keys are retained for review. A completed write followed by a failed
        archive deletion is made idempotent through restored_from_archive.
        """
        async with self._paper_session_lock:
            client = await self._get_client()
            archive_keys = sorted(await self._scan_matching_keys(
                client, "piluitus:paper:archive:position:*"
            ))
            restored = 0
            review = 0
            malformed = 0
            unresolved_ids: list[str] = []
            candidates: list[tuple[str, dict, dict, str, str]] = []
            identity_counts: dict[str, int] = {}
            identity_claim_counts: dict[str, int] = {}

            # First pass: validate every archive identity before writing any
            # journal row, so duplicate IDs cannot make the result order-dependent.
            for archive_key in archive_keys:
                archive = self._decode_json_value(await client.get(archive_key))
                fallback_id = archive_key.rsplit(":", 1)[-1]
                if not isinstance(archive, dict):
                    malformed += 1
                    unresolved_ids.append(fallback_id)
                    continue
                trade = archive.get("trade")
                if not isinstance(trade, dict):
                    malformed += 1
                    unresolved_ids.append(str(archive.get("trade_id") or fallback_id))
                    continue

                supplied_ids = [
                    str(value).strip()
                    for value in (archive.get("trade_id"), trade.get("id"), fallback_id)
                    if value is not None and str(value).strip()
                ]
                order_id = supplied_ids[0] if supplied_ids else ""
                if order_id:
                    identity_claim_counts[order_id] = identity_claim_counts.get(order_id, 0) + 1
                if (
                    not order_id
                    or len(set(supplied_ids)) != 1
                    or not self.is_paper_trade(trade, order_id)
                ):
                    malformed += 1
                    unresolved_ids.append(order_id or fallback_id or "UNKNOWN_ID")
                    log.critical(
                        "[PAPER POSITION RESTORE] archive identity conflict; retained for review: "
                        "key=%s archive_trade_id=%s embedded_trade_id=%s",
                        archive_key, archive.get("trade_id"), trade.get("id"),
                    )
                    continue

                identity_counts[order_id] = identity_counts.get(order_id, 0) + 1
                original_status = str(
                    archive.get("original_status") or trade.get("status") or "UNKNOWN"
                ).strip().upper()
                candidates.append((archive_key, archive, trade, order_id, original_status))

            # Count declared trade IDs even when one archive's key suffix
            # conflicts; otherwise a malformed duplicate could coexist with a
            # seemingly valid archive and make restore order-dependent.
            duplicate_ids = {
                order_id
                for counts in (identity_claim_counts, identity_counts)
                for order_id, count in counts.items()
                if count > 1
            }
            for archive_key, archive, trade, order_id, original_status in candidates:
                if order_id in duplicate_ids:
                    malformed += 1
                    unresolved_ids.append(order_id)
                    log.critical(
                        "[PAPER POSITION RESTORE] duplicate archive identity; "
                        "all matching archives retained: id=%s key=%s",
                        order_id, archive_key,
                    )
                    continue

                trade_key = f"piluitus:trade:{order_id}"
                existing_raw = await client.get(trade_key)
                if existing_raw is not None:
                    existing = self._decode_json_value(existing_raw)
                    # Retry-safe recovery if the prior run wrote the journal
                    # row but failed before deleting its source archive.
                    if (
                        isinstance(existing, dict)
                        and str(existing.get("id") or "").strip() == order_id
                        and existing.get("restored_from_archive") == archive_key
                    ):
                        await client.delete(archive_key)
                        if str(existing.get("status", "")).upper() == "STALE_REVIEW":
                            review += 1
                            unresolved_ids.append(order_id)
                        else:
                            restored += 1
                        continue

                    malformed += 1
                    unresolved_ids.append(order_id)
                    log.critical(
                        "[PAPER POSITION RESTORE] destination journal key already exists; "
                        "archive retained and existing row not overwritten: id=%s key=%s",
                        order_id, archive_key,
                    )
                    continue

                candidate = dict(trade)
                candidate["id"] = order_id
                if original_status in {"OPEN", "ACTIVE"}:
                    ticker = str(candidate.get("ticker") or "").strip().upper().split("@")[0]
                    side = str(candidate.get("side") or "").strip().upper()
                    entry = _positive_number(candidate.get("entry_price"))
                    stop = _positive_number(candidate.get("initial_stop_loss", candidate.get("stop_loss")))
                    current_stop = _positive_number(candidate.get("stop_loss"))
                    target = _positive_number(candidate.get("take_profit"))
                    quantity = _positive_number(candidate.get("volume", candidate.get("original_volume")))
                    structurally_valid = bool(
                        ticker and side in {"BUY", "SELL"}
                        and entry and stop and current_stop and target and quantity
                        and ((side == "BUY" and stop < entry < target)
                             or (side == "SELL" and target < entry < stop))
                        and (current_stop < target if side == "BUY" else target < current_stop)
                    )
                    if structurally_valid:
                        candidate["status"] = "OPEN"
                        candidate["restored_after_restart"] = True
                        candidate["restored_from_archive"] = archive_key
                        candidate["restored_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
                        candidate["carried_over_from_previous_session"] = True
                        candidate.setdefault(
                            "restart_reconciliation_status",
                            "RESTORED_FROM_COMPLETE_PAPER_JOURNAL",
                        )
                        restored += 1
                    else:
                        candidate["status"] = "STALE_REVIEW"
                        candidate["reconciliation_status"] = "REVIEW_REQUIRED"
                        candidate["stale_reason"] = "Archived OPEN PAPER trade failed structural restore validation."
                        candidate["stale_detected_at"] = datetime.now().astimezone().isoformat(timespec="seconds")
                        review += 1
                elif original_status == "STALE_REVIEW":
                    candidate["status"] = "STALE_REVIEW"
                    candidate["reconciliation_status"] = "REVIEW_REQUIRED"
                    review += 1
                else:
                    candidate["status"] = "STALE_REVIEW"
                    candidate["reconciliation_status"] = "REVIEW_REQUIRED"
                    candidate["stale_reason"] = f"Archive had unsupported unresolved status: {original_status}."
                    review += 1

                # Persist destination first. If archive deletion fails, the
                # restored_from_archive marker makes the next run idempotent.
                await RedisClient.write_trade(order_id, candidate, client=client)
                await client.delete(archive_key)
                if candidate.get("status") == "STALE_REVIEW":
                    unresolved_ids.append(order_id)

            result = {
                "restored_open_positions": restored,
                "positions_requiring_review": review,
                "malformed_archives": malformed,
                "unresolved_position_ids": sorted(set(unresolved_ids)),
                "archive_keys_scanned": len(archive_keys),
            }
            log.warning("[PAPER POSITION RESTORE] %s", result)
            return result

    async def clear_unreconciled_paper_positions(self) -> dict:
        """Delete only PAPER records explicitly quarantined as STALE_REVIEW.

        Closed PAPER history, verdicts, risk snapshots, LIVE records and all other
        storage keys are preserved. The corresponding active_orders references
        are removed by ID so stale entries cannot be rediscovered as active.
        """
        async with self._paper_session_lock:
            client = await self._get_client()
            snapshot = await self.get_paper_session_snapshot()
            stale_ids = {
                str(row.get("id") or "").strip()
                for row in snapshot.get("paper_trades", [])
                if isinstance(row, dict)
                and str(row.get("status", "")).upper() == "STALE_REVIEW"
                and str(row.get("reconciliation_status", "")).upper() == "REVIEW_REQUIRED"
                and str(row.get("id") or "").strip()
            }
            if not stale_ids:
                return {
                    "deleted_stale_positions": 0,
                    "deleted_trade_keys": 0,
                    "deleted_active_order_rows": 0,
                    "position_ids": [],
                    "preserved_paper_history_rows": snapshot["paper_history_count"],
                    "preserved_verdict_history_rows": snapshot["verdict_history_count"],
                    "preserved_verdict_execution_keys": snapshot["verdict_execution_count"],
                    "preserved_live_trade_keys": snapshot["live_trade_count"],
                    "preserved_live_history_rows": snapshot["live_history_count"],
                    "preserved_live_active_order_rows": snapshot["live_active_order_count"],
                    "storage_backend": snapshot["storage_backend"],
                    "aof_compacted": False,
                }

            matching_trade_keys: list[str] = []
            for key in await self._scan_matching_keys(client, "piluitus:trade:*"):
                fallback_id = key.rsplit(":", 1)[-1]
                if fallback_id not in stale_ids:
                    continue
                trade = self._decode_json_value(await client.get(key))
                if (
                    self.is_paper_trade(trade, fallback_id)
                    and isinstance(trade, dict)
                    and str(trade.get("status", "")).upper() == "STALE_REVIEW"
                    and str(trade.get("reconciliation_status", "")).upper() == "REVIEW_REQUIRED"
                ):
                    matching_trade_keys.append(key)

            deleted_trade_keys = (
                await client.delete(*matching_trade_keys) if matching_trade_keys else 0
            )

            orders_raw = await self._read_list_raw(client, "piluitus:active_orders")
            kept_orders: list[str] = []
            removed_order_rows = 0
            for raw in orders_raw:
                item = self._decode_json_value(raw)
                if not isinstance(item, dict):
                    kept_orders.append(raw)
                    continue
                nested = item.get("data") if isinstance(item.get("data"), dict) else item
                fallback_id = str(item.get("id") or nested.get("id") or "").strip()
                if fallback_id in stale_ids and self.is_paper_trade(nested, fallback_id):
                    removed_order_rows += 1
                    continue
                kept_orders.append(raw)
            if removed_order_rows:
                await self._replace_list_raw(client, "piluitus:active_orders", kept_orders)

            aof_compacted = False
            if isinstance(client, _InMemory):
                await client.compact_aof()
                aof_compacted = True

            result = {
                "deleted_stale_positions": len(matching_trade_keys),
                "deleted_trade_keys": int(deleted_trade_keys),
                "deleted_active_order_rows": removed_order_rows,
                "position_ids": sorted(stale_ids),
                "preserved_paper_history_rows": snapshot["paper_history_count"],
                "preserved_verdict_history_rows": snapshot["verdict_history_count"],
                "preserved_verdict_execution_keys": snapshot["verdict_execution_count"],
                "preserved_live_trade_keys": snapshot["live_trade_count"],
                "preserved_live_history_rows": snapshot["live_history_count"],
                "preserved_live_active_order_rows": snapshot["live_active_order_count"],
                "storage_backend": snapshot["storage_backend"],
                "aof_compacted": aof_compacted,
            }
            log.warning("🧹 STALE_REVIEW PAPER positions removed; other PAPER history preserved: %s", result)
            return result

    async def connect(self) -> None:
        """
        Открывает (или создаёт) соединение с Redis.
        Вызывать один раз при старте приложения (см. main.py).
        """
        self._redis = await RedisClient.get_client()
        log.info("✅ DBManager: соединение с Redis готово")

    @property
    def _client(self) -> Union[redis.Redis, _InMemory]:
        if self._redis is None:
            raise RuntimeError(
                "DBManager: Redis‑клиент не инициализирован. Вызовите await db.connect()"
            )
        return self._redis

    # ----------------------- журнал сделок (trade journal) -----------------------
    async def log_trade(self, order_id: str, trade_dict: dict) -> None:
        """Сохраняет/обновляет запись о сделке в Redis."""
        client = await self._get_client()
        await RedisClient.write_trade(order_id, trade_dict, client=client)
        log.debug("📝 atomically logged trade %s", order_id)

    async def persist_paper_closed_trade(
        self,
        order_id: str,
        trade_dict: dict,
        *,
        closed_list_key: str = "piluitus:paper:closed_trades",
        closed_max_len: int = 500,
        history_list_key: str = "piluitus:trade_history",
        history_max_len: int = 100,
    ) -> None:
        """Atomically persist the authoritative PAPER close and both realized journals."""
        normalized_id = str(order_id or "").strip()
        if not normalized_id or not isinstance(trade_dict, dict):
            raise ValueError("A non-empty PAPER trade ID and trade record are required")
        if str(trade_dict.get("id") or "").strip() != normalized_id:
            raise ValueError("PAPER close trade ID does not match its journal key")
        if str(trade_dict.get("mode") or "").strip().upper() != "PAPER":
            raise ValueError("Only PAPER trades may enter the realized PAPER journal")
        if str(trade_dict.get("status") or "").strip().upper() != "CLOSED":
            raise ValueError("Only CLOSED trades may enter the realized PAPER journal")
        if not isinstance(closed_list_key, str) or not closed_list_key:
            raise ValueError("closed_list_key must be a non-empty string")
        if not isinstance(history_list_key, str) or not history_list_key:
            raise ValueError("history_list_key must be a non-empty string")
        closed_limit = _positive_integer(closed_max_len)
        history_limit = _positive_integer(history_max_len)
        if closed_limit is None or history_limit is None:
            raise ValueError("PAPER close journal limits must be positive integers")

        trade_key = f"piluitus:trade:{normalized_id}"
        trade_payload = json.dumps(trade_dict, ensure_ascii=False, allow_nan=False)
        client = await self._get_client()
        if isinstance(client, _InMemory):
            await client.set_and_two_lpush_trim(
                trade_key, trade_payload, closed_list_key, history_list_key,
                trade_payload, closed_limit, history_limit,
            )
        else:
            if len({trade_key, closed_list_key, history_list_key}) != 3:
                raise ValueError("PAPER trade and journal keys must be distinct")
            # WATCH makes the identity check and the three writes one
            # optimistic transaction. Concurrent retries observe the first
            # committed close and become no-ops instead of duplicate LPUSHes.
            while True:
                pipeline = client.pipeline(transaction=True)
                try:
                    await pipeline.watch(trade_key)
                    existing_payload = await pipeline.get(trade_key)
                    if existing_payload is not None:
                        if isinstance(existing_payload, (bytes, bytearray)):
                            existing_payload = existing_payload.decode("utf-8")
                        try:
                            existing_row = json.loads(existing_payload)
                        except (TypeError, json.JSONDecodeError) as exc:
                            raise ValueError("Existing PAPER close record is not valid JSON") from exc
                        transition = _validate_paper_close_transition(existing_row, trade_dict)
                        if transition == "already_closed":
                            await pipeline.unwatch()
                            break
                    pipeline.multi()
                    pipeline.set(trade_key, trade_payload)
                    pipeline.lpush(closed_list_key, trade_payload)
                    pipeline.ltrim(closed_list_key, 0, closed_limit - 1)
                    pipeline.lpush(history_list_key, trade_payload)
                    pipeline.ltrim(history_list_key, 0, history_limit - 1)
                    await pipeline.execute()
                    break
                except WatchError:
                    # Another writer changed the trade key between WATCH and
                    # EXEC. Re-read and validate the winning close on retry.
                    continue
                finally:
                    await pipeline.reset()
        log.info("Atomically persisted PAPER close %s to trade and realized journals", normalized_id)

    async def get_active_positions(self) -> dict:
        """Возвращает словарь {order_id: trade_dict, ...} только для OPEN позиций."""
        client = await self._get_client()
        if client is None:
            raise RuntimeError("DBManager: Redis-клиент недоступен при чтении активных позиций")
        pattern = "piluitus:trade:*"
        cursor: int = 0
        result: dict = {}

        while True:
            cursor, raw_keys = await client.scan(cursor=cursor, match=pattern, count=200)
            for raw_key in raw_keys:
                key_str = raw_key.decode() if isinstance(raw_key, (bytes, bytearray)) else str(raw_key)
                raw = await client.get(key_str)
                if raw is None:
                    continue
                try:
                    trade = json.loads(raw)
                except (json.JSONDecodeError, TypeError, UnicodeDecodeError) as exc:
                    log.critical(
                        "❌ Corrupt trade JSON for key %s; active-position read aborted",
                        key_str,
                    )
                    raise RuntimeError(
                        f"Некорректная запись активной позиции: {key_str}"
                    ) from exc
                if not isinstance(trade, dict):
                    raise RuntimeError(
                        f"Некорректный формат активной позиции: {key_str}"
                    )
                if str(trade.get("status", "")).strip().upper() == "OPEN":
                    order_id = key_str.split(":")[-1]
                    result[order_id] = trade

            if cursor == 0:
                break

        log.debug("🔎 get_active_positions → %d open trades", len(result))
        return result

    # ----------------------- сквозной суточный риск-аудит -----------------------
    async def get_all_daily_trades(self) -> dict:
        """Возвращает ВСЕ сделки за день (OPEN и CLOSED) по маске ``piluitus:trade:*``."""
        client = await self._get_client()
        pattern = "piluitus:trade:*"
        cursor: int = 0
        result: dict = {}

        while True:
            cursor, raw_keys = await client.scan(cursor=cursor, match=pattern, count=200)
            for raw_key in raw_keys:
                key_str = raw_key.decode() if isinstance(raw_key, (bytes, bytearray)) else str(raw_key)
                raw = await client.get(key_str)
                if raw is None:
                    continue
                try:
                    trade = json.loads(raw)
                except (json.JSONDecodeError, TypeError, UnicodeDecodeError) as exc:
                    # This method is the authoritative full journal used by
                    # restart reconciliation and risk hydration. Silently
                    # skipping a corrupt key could hide an OPEN/STALE PAPER
                    # position and incorrectly release the entry lock.
                    log.critical("❌ Corrupt trade JSON for key %s; full journal read aborted", key_str)
                    raise RuntimeError(
                        f"Некорректная запись сделки в полном журнале: {key_str}"
                    ) from exc
                if not isinstance(trade, dict):
                    log.critical("❌ Invalid trade record shape for key %s; full journal read aborted", key_str)
                    raise RuntimeError(
                        f"Некорректный формат записи сделки в полном журнале: {key_str}"
                    )
                order_id = key_str.split(":")[-1]
                result[order_id] = trade

            if cursor == 0:
                break

        log.debug("🔎 get_all_daily_trades → %d total daily trades", len(result))
        return result

    # ----------------------- прочие геттеры/сеттеры -----------------------
    async def get_json(self, key: str) -> Optional[Any]:
        return await RedisClient.get_json(key)

    async def set_json(self, key: str, value: Any, ttl: Optional[int] = None) -> None:
        await RedisClient.set_json(key, value, ttl=ttl)

    async def push_to_list(self, key: str, item: Any, max_len: int = 500) -> None:
        await RedisClient.push_to_list(key, item, max_len)

    async def push_many_to_list(
        self, key: str, items: list[Any], max_len: int = 500
    ) -> None:
        """Append a batch to a bounded Redis list with one network round trip."""
        if not items:
            return
        limit = _positive_integer(max_len)
        if limit is None:
            raise ValueError("max_len must be a positive integer")
        client = await self._get_client()
        payloads = [json.dumps(item, ensure_ascii=False, allow_nan=False) for item in items]
        if isinstance(client, _InMemory):
            await client.lpush_many_trim(key, payloads, limit)
            return
        pipeline_factory = getattr(client, "pipeline", None)
        if callable(pipeline_factory):
            pipeline = pipeline_factory(transaction=True)
            pipeline.lpush(key, *payloads)
            pipeline.ltrim(key, 0, limit - 1)
            await pipeline.execute()
            return
        # Lightweight compatible clients may expose only the Redis list primitives.
        for payload in payloads:
            await client.lpush(key, payload)
        await client.ltrim(key, 0, limit - 1)

    async def get_list(self, key: str, start: int = 0, stop: int = -1) -> List[Any]:
        return await RedisClient.get_list(key, start, stop)

    # ----------------------- паника / очистка -----------------------
    async def clear_journal(self) -> None:
        """Полностью очищает журнал позиций – используется кнопкой «Паника»."""
        client = await self._get_client()
        pattern = "piluitus:trade:*"
        cursor: int = 0
        while True:
            cursor, raw_keys = await client.scan(cursor=cursor, match=pattern, count=200)
            if raw_keys:
                str_keys = [
                    k.decode() if isinstance(k, (bytes, bytearray)) else str(k)
                    for k in raw_keys
                ]
                await client.delete(*str_keys)
            if cursor == 0:
                break
        await client.delete("piluitus:active_orders")
        await client.delete("piluitus:paper:closed_trades")

        if isinstance(client, _InMemory):
            await client._append_aof({"cmd": "clear_trades"})
            
        log.warning("🧹 Журнал сделок полностью очищен (panic mode)")

    async def get_last_n_trades(self, n: int = 20) -> List[dict]:
        history = await RedisClient.get_list("piluitus:trade_history", 0, n - 1)
        return history
