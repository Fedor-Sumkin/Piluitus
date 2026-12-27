import asyncio
import json
import random
import logging
import math
from decimal import Decimal, InvalidOperation
import os
import time
from datetime import datetime, date, timedelta, timezone
from collections.abc import Callable
import websockets
import httpx
from db_manager import DBManager
from config import ASSET_METADATA, FINAM_TRADE_LOT_SIZES, LOT_SIZES, TICKERS_TO_TRADE, PAPER_TRADING, PAPER_DIAGNOSTIC_MODE

_MOSCOW_TZ = timezone(timedelta(hours=3), name="MSK")

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger("Piluitus.RealMarketSim")

# ======================================================================
# 1️⃣ РЕАЛИСТИЧНЫЙ СИМУЛЯТОР РЫНКА (HFT_STRESS_TESTER)
# ======================================================================
class RealMarketSimulator:
    def __init__(self, uri: str = "ws://127.0.0.1:8080/ws/frontend", batch_size: int = 10):
        self.uri = uri
        self.batch_size = batch_size  
        self.tickers = ["SBER", "GAZP"]
        
        # Математика процессов: Текущая цена, Справедливая средняя цена (Mean) и Скорость возврата (Theta)
        self.current_prices = {"SBER": 250.0, "GAZP": 130.0}
        self.mean_prices = {"SBER": 251.5, "GAZP": 130.8}
        self.theta = {"SBER": 0.05, "GAZP": 0.04}  # Коэффициент жесткости возврата к среднему
        
        self.is_running = False
        self.step_counter = 0

    def _generate_single_tick(self) -> dict:
        """
        Математическая модель Орнштейна-Уленбека с волнообразной внутридневной активностью.
        Генерирует реалистичные микро-тренды и флэт Мосбиржи.
        """
        self.step_counter += 1
        ticker = random.choice(self.tickers)
        
        # 1. Моделирование времени суток через синусоиду (Фазы: Утренний Гэп -> Обед -> Вечерний Импульс)
        market_activity_wave = abs(math.sin(self.step_counter / 500.0))
        
        # Реалистичная частота аномалий (0.5% вместо экстремальных 8%)
        anomaly_threshold = 0.005 * (1 + market_activity_wave * 2)
        is_anomaly = random.random() < anomaly_threshold

        current_price = self.current_prices[ticker]
        mean_price = self.mean_prices[ticker]
        theta = self.theta[ticker]

        if is_anomaly:
            # 💥 Импульс: Крупный институциональный Айсберг-ордер пробивает стакан
            direction = random.choice([-1, 1])
            price_change = direction * random.uniform(0.4, 1.2)  # Реалистичный скачок в %
            trade_volume = random.randint(8000, 25000)
            
            # Аномалия временно смещает справедливое среднее актива (смена тренда)
            self.mean_prices[ticker] += direction * (price_change * 0.3)
        else:
            # ⚪ Процесс возврата к среднему (Mean Reversion) + Гауссов шум
            drift = theta * (mean_price - current_price)
            noise = random.normalvariate(0, 0.05) if hasattr(random, "normalvariative") else random.gauss(0, 0.05)
            price_change = drift + noise
            trade_volume = random.randint(10, 300)

        # Пересчет и округление цены до шага цены Мосбиржи
        self.current_prices[ticker] += price_change
        final_price = round(self.current_prices[ticker], 4)
        if final_price <= 0: final_price = 0.01

        # Формируем индикаторы (Знак объема объема жестко привязан к импульсу)
        volume_spike_ratio = round(random.uniform(4.5, 8.5), 2) if is_anomaly else round(random.uniform(0.3, 1.1), 2)
        if is_anomaly and direction == -1:
            volume_spike_ratio = -abs(volume_spike_ratio) # Эмуляция истинного DUMP

        std_dev_val = round(random.uniform(1.5, 3.2), 2) if is_anomaly else round(random.uniform(0.05, 0.4), 2)
        atr_val = round(final_price * random.uniform(0.008, 0.015), 4)

        return {
            "event": "MARKET_UPDATE",
            "ticker": ticker,
            "security_code": ticker,
            "timestamp": datetime.now().isoformat(),
            "price": final_price,
            "last_price": final_price,
            "volume": trade_volume,
            "qty": trade_volume,
            "is_anomaly": is_anomaly,
            "order_book": {
                "bids": [[round(final_price * (1 - i*0.0001), 2), random.randint(100, 1500)] for i in range(1, 6)],
                "asks": [[round(final_price * (1 + i*0.0001), 2), random.randint(100, 1500)] for i in range(1, 6)]
            },
            "metrics": {
                "volume_spike": volume_spike_ratio,
                "std_dev": std_dev_val,
                "vwap": round(final_price * (1 + random.uniform(-0.0005, 0.0005)), 4),
                "atr": atr_val,
                "volatility": round(std_dev_val * 0.8, 2),
                "mean_price": round(mean_price, 4)
            }
        }

    def _serialize_batch(self, batch_data: list) -> str:
        return json.dumps(batch_data, ensure_ascii=False)

    async def generate_hft_stream(self):
        self.is_running = True
        logger.info(f"🔌 Подключение к реалистичному WebSocket-шлюзу: {self.uri}")
        
        try:
            async with websockets.connect(self.uri) as ws:
                logger.info("🟢 Симулятор запущен. Генерация волнового внутридневного потока Мосбиржи...")
                
                tick_counter = 0
                loop = asyncio.get_running_loop()
                
                while self.is_running:
                    batch = [self._generate_single_tick() for _ in range(self.batch_size)]
                    serialized_data = await loop.run_in_executor(None, self._serialize_batch, batch)
                    
                    await ws.send(serialized_data)
                    tick_counter += self.batch_size

                    if tick_counter % 500 == 0:
                        logger.info(f"📊 [РЕАЛ-СИМУЛЯТОР] Транслировано {tick_counter} тиков. Поток стабилизирован.")

                    await asyncio.sleep(0.35)

        except Exception as e:
            logger.error(f"❌ Ошибка в конвейере симулятора: {e}")
        finally:
            self.is_running = False
# ======================================================================
# 2️⃣ ВЫСОКОСКОРОСТНОЙ ПЕРСИСТЕНТНЫЙ РИСК-МЕНЕДЖЕР (RISK_MANAGER)
# ======================================================================
# LOT_SIZES is the maintained local exchange-lot reference; PAPER orders use it via FINAM_TRADE_LOT_SIZES.

class RiskManager:
    def __init__(
        self,
        max_risk_per_trade=0.005,
        daily_loss_limit=0.015,
        initial_deposit=40000.0,
        drawdown_warning_pct=0.03,
        max_drawdown_pct=0.05,
        loss_streak_3_pause_sec=600,
        loss_streak_5_pause_sec=1800,
        loss_streak_hard_stop=5,
        paper_diagnostic_mode: bool | None = None,
    ):
        self.initial_deposit = initial_deposit
        self.paper_diagnostic_mode = (
            PAPER_DIAGNOSTIC_MODE if paper_diagnostic_mode is None else bool(paper_diagnostic_mode)
        )
        self.current_equity = initial_deposit
        self.free_margin = initial_deposit
        self.total_session_pnl = 0.0
        self.realized_pnl = 0.0
        self.open_pnl = 0.0
        self.high_water_mark = max(0.0, float(initial_deposit))
        self.current_drawdown_pct = 0.0
        self.max_risk_per_trade = max_risk_per_trade
        self.daily_loss_limit = daily_loss_limit
        self.drawdown_warning_pct = max(0.0, min(float(drawdown_warning_pct), 0.50))
        self.max_drawdown_pct = max(
            self.drawdown_warning_pct, min(float(max_drawdown_pct), 0.50)
        )
        self.loss_streak_3_pause_sec = max(0, int(loss_streak_3_pause_sec))
        self.loss_streak_5_pause_sec = max(
            self.loss_streak_3_pause_sec, int(loss_streak_5_pause_sec)
        )
        self.loss_streak_hard_stop = max(3, int(loss_streak_hard_stop))
        self.block_trading = False
        self._drawdown_warning_active = False
        self._loss_streak_count = 0
        self._loss_pause_signature: str | None = None
        self._trading_block_reason: str | None = None
        self._loss_streak_pause_until: datetime | None = None
        self._last_loss_streak_diagnostic_signature: str | None = None
        self._paper_diagnostic_signatures: dict[str, str] = {}
        self._last_risk_snapshot_monotonic = 0.0
        self._cached_trading_allowed: bool | None = None
        self._balance_initialized = False
        self._blocked_date: date | None = None
        self.open_pnl_provider: Callable[[], float] | None = None
        self.open_assets_cost_provider: Callable[[], float] | None = None

    @classmethod
    async def update_finam_lot_sizes(cls, finam_broker_client=None, paper_mode: bool | None = None):
        """Load PAPER lot multipliers from LOT_SIZES and refresh Finam price-step metadata."""
        risk_logger = logging.getLogger("Piluitus.RiskManager")
        is_paper = PAPER_TRADING if paper_mode is None else bool(paper_mode)
        if not LOT_SIZES and not TICKERS_TO_TRADE:
            risk_logger.error("❌ Список инструментов пуст: Finam metadata refresh невозможен.")
            return
        asset_method = getattr(finam_broker_client, "get_asset", None) if finam_broker_client is not None else None
        if finam_broker_client is None or not callable(asset_method):
            risk_logger.error(
                "Finam GetAsset metadata source unavailable; confirmed tick rules are preserved "
                "and entries without valid price-step metadata remain blocked."
            )
            return

        params_method = getattr(finam_broker_client, "get_asset_params", None)
        account_id = str(getattr(finam_broker_client, "account_id", "") or "").strip()
        account_id_source = str(
            getattr(finam_broker_client, "account_id_source", "") or "authenticated_session"
        )
        # Finam REST GetAsset requires account_id even for read-only instrument metadata.
        # PAPER resolves a token-authorized metadata context, never the execution account.
        metadata_account_id = str(
            getattr(finam_broker_client, "metadata_account_id", "") or ""
        ).strip()
        metadata_account_id_source = str(
            getattr(finam_broker_client, "metadata_account_id_source", "") or "unresolved"
        )
        if is_paper and not metadata_account_id:
            discover_metadata = getattr(finam_broker_client, "discover_metadata_account_id", None)
            if callable(discover_metadata):
                try:
                    resolved = await discover_metadata()
                    metadata_account_id = str(
                        getattr(finam_broker_client, "metadata_account_id", "") or resolved or ""
                    ).strip()
                    metadata_account_id_source = str(
                        getattr(finam_broker_client, "metadata_account_id_source", "")
                        or ("session_details" if metadata_account_id else "unresolved")
                    )
                except Exception as exc:
                    risk_logger.warning(
                        "[FINAM METADATA] PAPER read-only account discovery failed: %s",
                        type(exc).__name__,
                    )
        if is_paper and (
            not metadata_account_id or metadata_account_id.upper() == "UNKNOWN_ACCOUNT"
        ):
            metadata_account_id = ""
            risk_logger.warning(
                "[FINAM METADATA] PAPER GetAsset skipped: Finam REST requires account_id, "
                "but the authenticated token has no resolved account_ids. Static LOT_SIZES "
                "remain active; MINSTEP refresh is unavailable until a token-authorized "
                "account is selected in Finam."
            )
        if not is_paper and not account_id:
            discover = getattr(finam_broker_client, "discover_accounts", None)
            if callable(discover):
                try:
                    resolved = await discover()
                    account_id = str(
                        getattr(finam_broker_client, "account_id", "") or resolved or ""
                    ).strip()
                    account_id_source = str(
                        getattr(finam_broker_client, "account_id_source", "")
                        or "authenticated_session"
                    )
                except Exception as exc:
                    risk_logger.warning(
                        "[FINAM METADATA] account discovery failed: %s",
                        type(exc).__name__,
                    )
        if not is_paper and (not account_id or account_id.upper() == "UNKNOWN_ACCOUNT"):
            account_id = ""
            risk_logger.error(
                "⛔ [FINAM METADATA] account_id was not resolved from the authenticated "
                "Finam session; LIVE GetAssetParams is skipped and LIVE entries remain blocked."
            )

        # PAPER and LIVE both use Finam GetAssetParams for the authoritative share multiplier.
        metadata_request_account_id = metadata_account_id if is_paper else account_id
        metadata_source_label = "FINAM_GET_ASSET"
        if not is_paper and not callable(params_method):
            risk_logger.error(
                "Finam GetAssetParams unavailable; no account-specific lot values will authorize LIVE orders."
            )

        # Pace external metadata calls and avoid an uncontrolled startup burst.
        # Finam documents a 200 requests/minute REST limit; the default
        # 0.36-second spacing stays below that ceiling for the 88-symbol universe.
        semaphore = asyncio.Semaphore(6)
        request_lock = asyncio.Lock()
        interval_env = "FINAM_METADATA_REQUEST_INTERVAL_SEC"
        interval_default = "0.36"
        try:
            request_interval_sec = float(os.getenv(interval_env, interval_default))
        except (TypeError, ValueError, OverflowError):
            request_interval_sec = float(interval_default)
        if not math.isfinite(request_interval_sec) or request_interval_sec < 0.0:
            request_interval_sec = float(interval_default)
        next_request_at = 0.0
        updated_lots = failed_lots = updated_metadata = failed_metadata = 0
        blocked_not_tradable = 0
        paper_lot_failure_examples: list[str] = []

        async def call_limited(method, ticker: str):
            nonlocal next_request_at
            async with request_lock:
                wait_sec = max(0.0, next_request_at - time.monotonic())
                if wait_sec > 0.0:
                    await asyncio.sleep(wait_sec)
                next_request_at = time.monotonic() + request_interval_sec
            # Finam GetAsset requires an explicit, token-authorized account_id.
            # PAPER uses metadata_account_id only; LIVE uses its execution account_id.
            if not metadata_request_account_id:
                return None
            return await method(ticker, account_id=metadata_request_account_id)

        async def refresh_one(ticker: str) -> None:
            nonlocal updated_lots, failed_lots, updated_metadata, failed_metadata, blocked_not_tradable
            normalized = str(ticker or "").strip().upper().split("@", 1)[0]
            if not normalized:
                return
            try:
                raw_static_lot = LOT_SIZES.get(normalized, 0)
                static_lot_float = float(raw_static_lot)
                static_lot = int(static_lot_float)
                if (
                    isinstance(raw_static_lot, bool)
                    or not math.isfinite(static_lot_float)
                    or static_lot <= 0
                    or static_lot_float != static_lot
                ):
                    static_lot = 0
            except (TypeError, ValueError, OverflowError):
                static_lot = 0
            async with semaphore:
                asset_payload = None
                params_payload = None
                asset_market_ok = False
                # Never issue GetAsset without the required Finam account context.
                if callable(asset_method) and metadata_request_account_id:
                    try:
                        asset_payload = await call_limited(asset_method, normalized)
                    except Exception as exc:
                        risk_logger.warning(
                            "[FINAM METADATA] GetAsset %s raised locally: %s",
                            normalized, type(exc).__name__,
                        )
                        asset_payload = None
                if callable(params_method) and metadata_request_account_id:
                    try:
                        params_payload = await call_limited(params_method, normalized)
                    except Exception as exc:
                        risk_logger.warning(
                            "[FINAM METADATA] GetAssetParams %s failed locally: %s",
                            normalized, type(exc).__name__,
                        )
                        params_payload = None

            # Finam REST payloads may expose the asset as a nested object and
            # protobuf scalar wrappers may appear as {"value": "..."} or as
            # attribute objects. Normalize both forms before reading lot_size.
            def field(source, *names):
                if isinstance(source, dict):
                    for name in names:
                        if name in source:
                            return source[name]
                else:
                    for name in names:
                        candidate = getattr(source, name, None)
                        if candidate is not None:
                            return candidate
                return None

            confirmed_trade_lot = 0
            params_data = field(params_payload, "asset_params", "params", "data") or params_payload
            if isinstance(params_data, dict):
                raw_trade_lot = field(params_data, "trade_lot_size", "tradeLotSize")
                tradable_raw = field(params_data, "is_tradable", "isTradable", "tradeable")
                if isinstance(tradable_raw, dict):
                    tradable_raw = field(tradable_raw, "value")
                is_tradable = tradable_raw is True or (isinstance(tradable_raw, str) and tradable_raw.strip().lower() in {"true", "1", "yes"})
                if isinstance(raw_trade_lot, dict):
                    raw_trade_lot = field(raw_trade_lot, "value")
                try:
                    parsed_lot = Decimal(str(raw_trade_lot))
                    if parsed_lot.is_finite() and parsed_lot > 0 and parsed_lot == parsed_lot.to_integral_value() and is_tradable:
                        confirmed_trade_lot = int(parsed_lot)
                except (InvalidOperation, TypeError, ValueError, OverflowError):
                    confirmed_trade_lot = 0

            asset_data = field(asset_payload, "asset", "data") or asset_payload
            if not isinstance(asset_data, dict):
                try:
                    asset_data = vars(asset_data)
                except (TypeError, AttributeError):
                    asset_data = None

            def scalar(value):
                # Unwrap common protobuf/JSON scalar wrappers without accepting
                # arbitrary objects or silently coercing booleans.
                for _ in range(3):
                    if isinstance(value, dict):
                        next_value = field(value, "value", "units", "amount")
                        if next_value is None:
                            return None
                        value = next_value
                    elif not isinstance(value, (str, int, float)) and value is not None:
                        next_value = getattr(value, "value", None)
                        if next_value is None:
                            return None
                        value = next_value
                    else:
                        break
                if isinstance(value, bool):
                    return None
                return value

            if isinstance(asset_data, dict):
                try:
                    decimals_raw = scalar(field(asset_data, "decimals"))
                    min_step_raw = scalar(field(asset_data, "min_step", "minStep"))
                    decimals = int(decimals_raw) if decimals_raw is not None else -1
                    min_step = int(min_step_raw) if min_step_raw is not None else 0
                    mic = str(scalar(field(asset_data, "mic", "exchange_mic")) or "").strip().upper()
                    symbol = str(scalar(field(asset_data, "symbol", "ticker")) or "")
                    asset_market_ok = (
                        mic == "MISX"
                        or symbol.upper().endswith("@MISX")
                    )

                    price_step_raw = field(asset_data, "price_step", "priceStep")
                    price_step_data = field(price_step_raw, "price_step", "priceStep") or price_step_raw
                    dynamic_rule = None
                    if price_step_data is not None:
                        threshold_raw = scalar(field(price_step_data, "threshold_price", "thresholdPrice"))
                        below_raw = scalar(field(price_step_data, "step"))
                        above_raw = scalar(field(price_step_data, "step_from_threshold", "stepFromThreshold"))
                        try:
                            threshold = float(threshold_raw)
                            below_step = float(below_raw)
                            above_step = float(above_raw)
                            if (
                                math.isfinite(threshold) and threshold > 0.0
                                and math.isfinite(below_step) and below_step > 0.0
                                and math.isfinite(above_step) and above_step > 0.0
                            ):
                                dynamic_rule = {
                                    "threshold_price": threshold,
                                    "step": below_step,
                                    "step_from_threshold": above_step,
                                }
                        except (TypeError, ValueError, OverflowError):
                            dynamic_rule = None

                    fixed_tick = (
                        min_step / (10 ** decimals)
                        if 0 <= decimals <= 10 and min_step > 0 else 0.0
                    )
                    metadata_valid = (
                        0 <= decimals <= 10
                        and asset_market_ok
                        and (fixed_tick > 0.0 or dynamic_rule is not None)
                    )
                    if metadata_valid:
                        ASSET_METADATA[normalized] = {
                            "symbol": symbol or f"{normalized}@MISX",
                            "decimals": decimals,
                            "min_step": min_step,
                            "price_tick": fixed_tick,
                            "price_step": dynamic_rule,
                            "lot_size": confirmed_trade_lot,
                            "quote_currency": str(scalar(field(asset_data, "quote_currency", "quoteCurrency")) or ""),
                            "metadata_source": metadata_source_label,
                        }
                        updated_metadata += 1
                    else:
                        failed_metadata += 1
                except (TypeError, ValueError, OverflowError, ZeroDivisionError):
                    failed_metadata += 1
            elif callable(asset_method):
                failed_metadata += 1

            if confirmed_trade_lot > 0:
                FINAM_TRADE_LOT_SIZES[normalized] = confirmed_trade_lot
                updated_lots += 1
            elif params_payload is None and FINAM_TRADE_LOT_SIZES.get(normalized, 0) > 0:
                # Keep a previously confirmed session value through transient REST outages.
                updated_lots += 1
            else:
                FINAM_TRADE_LOT_SIZES.pop(normalized, None)
                failed_lots += 1
                if is_paper and len(paper_lot_failure_examples) < 8:
                    paper_lot_failure_examples.append(normalized + ': Finam GetAssetParams.trade_lot_size unavailable or not tradable')
                elif not is_paper:
                    blocked_not_tradable += 1

        symbols_to_refresh = list(dict.fromkeys(list(LOT_SIZES) + list(TICKERS_TO_TRADE)))
        await asyncio.gather(*(refresh_one(ticker) for ticker in symbols_to_refresh))
        risk_logger.info(
            "📦 [FINAM METADATA SUMMARY] mode=%s account_context=%s; "
            "lot multiplier confirmed=%d/%d; unavailable=%d (new entries blocked); "
            "not_tradable_or_unconfirmed=%d; tick-size=%d/%d; metadata unavailable=%d (static tick-size retained); "
            "PAPER lot failure examples=%s.",
            "PAPER" if is_paper else "LIVE",
            (
                (
                    f"metadata_only:{metadata_account_id_source}:{bool(metadata_account_id)}"
                    if is_paper else f"{account_id_source}:{bool(account_id)}"
                )
            ),
            updated_lots, len(symbols_to_refresh), failed_lots, blocked_not_tradable,
            updated_metadata, len(symbols_to_refresh), failed_metadata,
            "; ".join(paper_lot_failure_examples) if paper_lot_failure_examples else "-",
        )

    async def _load_balance_from_broker(self, finam_broker_client) -> float:
        """
        🚀 ЗАГЛУШКА НА БУДУЩЕЕ: Прямой запрос баланса (Equity) у брокера Финам.
        Раскомментировать и настроить, когда перейдем на реальный счет.
        """
        try:
            # response = await finam_broker_client.get_portfolio()
            # return float(response.get("equity") or response.get("balance", self.initial_deposit))
            return self.initial_deposit
        except Exception:
            return self.initial_deposit

    async def _sync_configured_deposit(self, redis_inst) -> None:
        """Keep persisted start capital aligned with configured account capital.

        TRADING_DEPOSIT is authoritative for this run. Only the deposit metadata key
        is synchronized; trades, positions, verdicts, and risk history are untouched.
        """
        risk_logger = logging.getLogger("Piluitus.RiskManager")
        key = "piluitus:risk:persistent_balance"
        try:
            configured = float(self.initial_deposit)
        except (TypeError, ValueError, OverflowError) as exc:
            raise RuntimeError("Некорректный стартовый депозит в конфигурации.") from exc
        if not math.isfinite(configured) or configured < 0.0:
            raise RuntimeError("Стартовый депозит должен быть конечным неотрицательным числом.")

        saved_raw = await redis_inst.get(key)
        if saved_raw is None:
            await redis_inst.set(key, f"{configured:.2f}")
            risk_logger.info(
                "🆕 [PERSISTENCE] Зафиксирован стартовый депозит из конфигурации: %.2f ₽",
                configured,
            )
            return

        try:
            saved = float(saved_raw)
        except (TypeError, ValueError, OverflowError):
            saved = float("nan")

        if not math.isfinite(saved) or saved < 0.0 or not math.isclose(
            saved, configured, rel_tol=0.0, abs_tol=0.01
        ):
            await redis_inst.set(key, f"{configured:.2f}")
            risk_logger.warning(
                "⚠️ [PERSISTENCE] Сохранённый депозит (%r ₽) отличается от конфигурации "
                "(%.2f ₽); используем TRADING_DEPOSIT и синхронизируем только ключ %s. "
                "Журнал сделок и остальные данные Redis сохранены.",
                saved_raw,
                configured,
                key,
            )
            return

        risk_logger.info(
            "💾 [PERSISTENCE] Депозит Redis согласован с конфигурацией: %.2f ₽",
            configured,
        )

    async def is_trading_allowed(
        self, db: DBManager, *, force_refresh: bool = False
    ) -> bool:
        """Apply daily loss, high-water drawdown and global loss-streak safeguards.

        force_refresh is used at the final execution boundary so a candidate
        approved before a new loss-streak lock cannot slip through a cached
        pre-LLM risk decision.
        """
        risk_logger = logging.getLogger("Piluitus.RiskManager")
        self._guardian_daily_pnl_rub = None
        now = datetime.now(_MOSCOW_TZ).replace(tzinfo=None)
        today = now.date()
        now_monotonic = time.monotonic()

        # Full journal scans are cached briefly to avoid one SCAN per market tick.
        if (
            not force_refresh
            and self._cached_trading_allowed is not None
            and now_monotonic - self._last_risk_snapshot_monotonic < 1.0
            and self._blocked_date in (None, today)
        ):
            return self._cached_trading_allowed

        def _cache_result(allowed: bool) -> bool:
            self._cached_trading_allowed = allowed
            self._last_risk_snapshot_monotonic = time.monotonic()
            return allowed

        def _diagnostic_warning(protection: str, signature: str, message: str, *args) -> None:
            if self._paper_diagnostic_signatures.get(protection) == signature:
                return
            self._paper_diagnostic_signatures[protection] = signature
            risk_logger.warning(message, *args)

        if self._blocked_date is not None and self._blocked_date != today:
            self.block_trading = False
            self._blocked_date = None
            self._loss_pause_signature = None
            self._trading_block_reason = None
            self._loss_streak_pause_until = None
            self._last_loss_streak_diagnostic_signature = None
            risk_logger.warning(
                "🌅 Новая торговая дата MSK: дневная блокировка и серия убытков текущей сессии "
                "сбрасываются; долгосрочный HWM и накопленная просадка сохраняются."
            )
        if self.block_trading:
            if not self._trading_block_reason:
                self._trading_block_reason = "RISK_GUARD"
            return _cache_result(False)

        # Clear only transient reasons before evaluating this fresh risk snapshot.
        self._trading_block_reason = None
        self._loss_streak_pause_until = None

        def _parse_trade_datetime(trade: dict) -> datetime | None:
            for field in (
                "exit_timestamp", "closed_at", "timestamp",
                "entry_timestamp", "created_at",
            ):
                raw = trade.get(field)
                if not raw:
                    continue
                try:
                    parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                    if parsed.tzinfo is not None:
                        parsed = parsed.astimezone(_MOSCOW_TZ).replace(tzinfo=None)
                    # Naive legacy timestamps were produced by the trading process;
                    # interpret them in Moscow exchange time, not the host PC timezone.
                    return parsed
                except (TypeError, ValueError, OverflowError):
                    continue
            return None

        try:
            redis_inst = getattr(db, "redis", getattr(db, "_redis", None))
            if redis_inst is None:
                raise RuntimeError("Redis/Memurai недоступен при проверке риска.")

            if not self._balance_initialized:
                await self._sync_configured_deposit(redis_inst)
                self._balance_initialized = True

            get_all_trades = getattr(db, "get_all_daily_trades", None)
            if not callable(get_all_trades):
                raise RuntimeError("DBManager не предоставляет полный индекс сделок.")
            all_trade_rows = await get_all_trades()
            if not isinstance(all_trade_rows, dict):
                raise RuntimeError("Полный индекс сделок имеет некорректный формат.")

            expected_mode = (
                "PAPER"
                if os.getenv("PAPER_TRADING", "True").strip().lower() in {"1", "true", "yes", "on"}
                else "LIVE"
            )
            if self.paper_diagnostic_mode and expected_mode != "PAPER":
                raise RuntimeError(
                    "PAPER_DIAGNOSTIC_MODE is enabled while runtime mode is not PAPER; "
                    "risk checks fail closed."
                )
            trades_by_id: dict[str, dict] = {}
            for order_id, trade in all_trade_rows.items():
                if not isinstance(trade, dict):
                    continue
                mode = str(trade.get("mode", "")).upper()
                if mode and mode != expected_mode:
                    continue
                identity = str(trade.get("id") or order_id).strip()
                if identity:
                    trades_by_id[identity] = dict(trade)

            # Merge bounded history only for legacy records absent from the per-order ledger.
            history = await redis_inst.lrange("piluitus:trade_history", 0, -1)
            for index, raw_trade in enumerate(history or []):
                try:
                    trade = json.loads(raw_trade) if isinstance(raw_trade, (str, bytes, bytearray)) else raw_trade
                except (TypeError, ValueError, json.JSONDecodeError):
                    risk_logger.warning("Пропущена некорректная строка trade_history[%d].", index)
                    continue
                if not isinstance(trade, dict):
                    continue
                mode = str(trade.get("mode", "")).upper()
                if mode and mode != expected_mode:
                    continue
                identity = str(trade.get("id") or trade.get("order_id") or "").strip()
                if not identity:
                    identity = "legacy:" + "|".join(
                        str(trade.get(field, ""))
                        for field in ("exit_timestamp", "ticker", "side", "entry_price", "exit_price", "pnl")
                    )
                trades_by_id.setdefault(identity, dict(trade))

            closed_trades: list[tuple[datetime, dict]] = []
            total_daily_pnl_rub = 0.0
            total_realized_pnl_rub = 0.0
            for trade in trades_by_id.values():
                if str(trade.get("status", "")).upper() != "CLOSED":
                    continue
                try:
                    trade_pnl = float(trade.get("pnl", 0.0) or 0.0)
                except (TypeError, ValueError, OverflowError) as pnl_exc:
                    raise RuntimeError("В закрытой сделке обнаружен некорректный PnL.") from pnl_exc
                if not math.isfinite(trade_pnl):
                    raise RuntimeError("В закрытой сделке обнаружен нечисловой PnL.")
                total_realized_pnl_rub += trade_pnl
                closed_at = _parse_trade_datetime(trade)
                if closed_at is not None:
                    closed_trades.append((closed_at, trade))
                    if closed_at.date() == today:
                        total_daily_pnl_rub += trade_pnl

            journal = await db.get_active_positions()
            total_open_pnl_rub = 0.0
            if self.open_pnl_provider is None and isinstance(journal, dict):
                for trade in journal.values():
                    if not isinstance(trade, dict):
                        continue
                    position_pnl = float(trade.get("pnl", 0.0) or 0.0)
                    if not math.isfinite(position_pnl):
                        raise RuntimeError("Нечисловой плавающий PnL открытой позиции.")
                    total_open_pnl_rub += position_pnl
                    opened_at = _parse_trade_datetime(trade)
                    if opened_at is None or opened_at.date() == today:
                        total_daily_pnl_rub += position_pnl

            if self.open_pnl_provider is not None:
                try:
                    open_pnl = float(self.open_pnl_provider())
                    if not math.isfinite(open_pnl):
                        raise ValueError("open PnL is not finite")
                    total_open_pnl_rub += open_pnl
                    total_daily_pnl_rub += open_pnl
                except Exception as provider_exc:
                    raise RuntimeError(f"Не удалось получить плавающий PnL: {provider_exc}") from provider_exc

            # Match the exact realized-plus-open daily PnL used by the guard.
            self._guardian_daily_pnl_rub = total_daily_pnl_rub
            self.realized_pnl = round(total_realized_pnl_rub, 2)
            self.open_pnl = round(total_open_pnl_rub, 2)
            self.total_session_pnl = round(total_realized_pnl_rub + total_open_pnl_rub, 2)
            self.current_equity = round(self.initial_deposit + total_realized_pnl_rub + total_open_pnl_rub, 2)

            if self.open_assets_cost_provider is not None:
                try:
                    assets_cost = float(self.open_assets_cost_provider())
                    self.free_margin = (
                        round(self.initial_deposit + self.realized_pnl - assets_cost, 2)
                        if math.isfinite(assets_cost) and assets_cost >= 0.0 else 0.0
                    )
                except Exception as provider_exc:
                    risk_logger.warning("Не удалось получить себестоимость открытых PAPER-позиций: %s", provider_exc)
                    self.free_margin = 0.0
            else:
                self.free_margin = self.current_equity

            await redis_inst.set(
                "piluitus:risk:balance_state",
                json.dumps({
                    "equity": self.current_equity,
                    "free_margin": self.free_margin,
                    "pnl": self.total_session_pnl,
                    "realized_pnl": self.realized_pnl,
                    "open_pnl": self.open_pnl,
                }),
            )

            hwm_key = f"piluitus:risk:high_water_mark:{expected_mode}"
            raw_hwm = await redis_inst.get(hwm_key)
            if raw_hwm is None:
                # On first deployment, rebuild the realized equity peak from the
                # full close sequence instead of treating current equity as the peak.
                reconstructed_equity = float(self.initial_deposit)
                reconstructed_high_water_mark = reconstructed_equity
                for closed_at, closed_trade in sorted(closed_trades, key=lambda row: row[0]):
                    historical_pnl = float(closed_trade.get("pnl", 0.0) or 0.0)
                    reconstructed_equity += historical_pnl
                    reconstructed_high_water_mark = max(
                        reconstructed_high_water_mark, reconstructed_equity
                    )
                high_water_mark = max(
                    reconstructed_high_water_mark, self.current_equity
                )
                risk_logger.info(
                    "[EQUITY DRAWDOWN] HWM впервые восстановлен из полного журнала: %.2f ₽.",
                    high_water_mark,
                )
            else:
                high_water_mark = float(raw_hwm)
                if not math.isfinite(high_water_mark) or high_water_mark <= 0.0:
                    raise RuntimeError("Некорректный equity high-water mark.")
            high_water_mark = max(high_water_mark, self.current_equity)
            self.high_water_mark = round(high_water_mark, 2)
            self.current_drawdown_pct = max(0.0, (high_water_mark - self.current_equity) / high_water_mark)
            await redis_inst.set(hwm_key, f"{self.high_water_mark:.2f}")

            if self.current_drawdown_pct >= self.drawdown_warning_pct:
                if not self._drawdown_warning_active:
                    risk_logger.warning(
                        "⚠️ [EQUITY DRAWDOWN] Просадка от HWM %.2f ₽ достигла %.2f%% "
                        "(equity=%.2f ₽, порог=%.2f%%).",
                        self.high_water_mark, self.current_drawdown_pct * 100.0,
                        self.current_equity, self.drawdown_warning_pct * 100.0,
                    )
                self._drawdown_warning_active = True
            else:
                self._drawdown_warning_active = False

            if self.current_drawdown_pct >= self.max_drawdown_pct:
                if self.paper_diagnostic_mode and expected_mode == "PAPER":
                    _diagnostic_warning(
                        "equity_drawdown", f"{today.isoformat()}:{self.max_drawdown_pct:.8f}",
                        "[PAPER DIAGNOSTIC WOULD-TRIGGER] protection=EQUITY_DRAWDOWN "
                        "observed=%.4f threshold=%.4f enforcement=log_only; entries remain eligible.",
                        self.current_drawdown_pct, self.max_drawdown_pct,
                    )
                else:
                    self._trading_block_reason = "EQUITY_DRAWDOWN"
                    risk_logger.critical(
                        "🛑 [EQUITY DRAWDOWN GUARD] Просадка %.2f%% от HWM достигла лимита %.2f%%; "
                        "новые входы заблокированы, открытые позиции продолжают сопровождаться.",
                        self.current_drawdown_pct * 100.0, self.max_drawdown_pct * 100.0,
                    )
                    return _cache_result(False)
            elif self.paper_diagnostic_mode and expected_mode == "PAPER":
                self._paper_diagnostic_signatures.pop("equity_drawdown", None)

            closed_trades.sort(key=lambda row: row[0])
            # Consecutive-loss pauses are scoped to the current Moscow trading
            # date. Older losses remain in realized PnL and HWM drawdown, but a
            # Friday streak must not automatically pause Monday's first entry.
            session_closed_trades = [
                row for row in closed_trades if row[0].date() == today
            ]
            loss_streak = 0
            latest_loss_at: datetime | None = None
            recent_loss_rows: list[tuple[datetime, dict]] = []
            for closed_at, trade in reversed(session_closed_trades):
                pnl = float(trade.get("pnl", 0.0) or 0.0)
                if pnl >= 0.0:
                    break
                loss_streak += 1
                recent_loss_rows.append((closed_at, trade))
                if latest_loss_at is None:
                    latest_loss_at = closed_at
            self._loss_streak_count = loss_streak

            # Keep the pause durations unchanged, but scope the consecutive-loss
            # trigger to this Moscow trading date and audit the exact source trades.
            diagnostic_signature = (
                f"{today.isoformat()}:{expected_mode}:{loss_streak}:"
                f"{latest_loss_at.isoformat() if latest_loss_at is not None else 'none'}"
            )
            if diagnostic_signature != self._last_loss_streak_diagnostic_signature:
                recent_details = []
                for closed_at, trade in recent_loss_rows[:7]:
                    recent_details.append(
                        f"{str(trade.get('ticker') or '?').upper()}/"
                        f"{str(trade.get('side') or '?').upper()}:"
                        f"{float(trade.get('pnl', 0.0) or 0.0):+.2f}₽@"
                        f"{closed_at.isoformat(timespec='seconds')}"
                        f"[mode={str(trade.get('mode') or 'LEGACY_UNTAGGED').upper()},"
                        f"id={str(trade.get('id') or trade.get('order_id') or '?')[:16]}]"
                    )
                risk_logger.info(
                    "[SESSION LOSS STREAK AUDIT] session_date=%s mode=%s; consecutive_losses=%d; "
                    "latest_loss=%s; recent_losses_newest_first=%s; "
                    "historical_drawdown_uses_full_closed_journal=true",
                    today.isoformat(), expected_mode, loss_streak,
                    latest_loss_at.isoformat(timespec="seconds") if latest_loss_at else "нет",
                    " | ".join(recent_details) if recent_details else "нет",
                )
                self._last_loss_streak_diagnostic_signature = diagnostic_signature

            if loss_streak >= self.loss_streak_hard_stop:
                signature = f"{today.isoformat()}:{expected_mode}:{loss_streak}:{latest_loss_at.isoformat() if latest_loss_at else 'none'}"
                if expected_mode == "PAPER":
                    if signature != self._loss_pause_signature:
                        risk_logger.warning(
                            "⚠️ [PAPER LOSS STREAK OBSERVATION] session_date=%s; "
                            "%d consecutive net losses (observation threshold=%d). "
                            "PAPER entries remain eligible; daily-loss, drawdown, "
                            "position-risk and instrument circuit breakers remain active.",
                            today.isoformat(), loss_streak, self.loss_streak_hard_stop,
                        )
                        self._loss_pause_signature = signature
                else:
                    if signature != self._loss_pause_signature:
                        risk_logger.critical(
                            "🛑 [SESSION LOSS HARD STOP] session_date=%s mode=%s; "
                            "%d последовательных убыточных сделок (порог=%d). "
                            "Новые входы заблокированы до следующей торговой даты MSK.",
                            today.isoformat(), expected_mode, loss_streak,
                            self.loss_streak_hard_stop,
                        )
                        self._loss_pause_signature = signature
                    self.block_trading = True
                    self._blocked_date = today
                    self._trading_block_reason = "LOSS_STREAK_HARD_STOP"
                    return _cache_result(False)

            # Explicit PAPER diagnostic mode observes both streak thresholds
            # without applying either cooldown. Normal PAPER/LIVE behavior is unchanged.
            pause_sec = (
                0 if self.paper_diagnostic_mode and expected_mode == "PAPER"
                else self.loss_streak_3_pause_sec
                if expected_mode == "PAPER" and loss_streak >= 3
                else self.loss_streak_5_pause_sec if loss_streak >= 5
                else self.loss_streak_3_pause_sec if loss_streak >= 3
                else 0
            )
            if self.paper_diagnostic_mode and expected_mode == "PAPER" and loss_streak >= 3:
                _diagnostic_warning(
                    "loss_streak",
                    f"{today.isoformat()}:{loss_streak}:{latest_loss_at.isoformat() if latest_loss_at else 'none'}",
                    "[PAPER DIAGNOSTIC WOULD-TRIGGER] protection=LOSS_STREAK "
                    "observed=%d thresholds=3,5 enforcement=log_only; entries remain eligible.",
                    loss_streak,
                )
            elif self.paper_diagnostic_mode and expected_mode == "PAPER":
                self._paper_diagnostic_signatures.pop("loss_streak", None)
            if pause_sec > 0 and latest_loss_at is not None:
                pause_until = latest_loss_at + timedelta(seconds=pause_sec)
                if now < pause_until:
                    self._trading_block_reason = "LOSS_STREAK_PAUSE"
                    self._loss_streak_pause_until = pause_until
                    signature = f"{today.isoformat()}:{loss_streak}:{latest_loss_at.isoformat()}:{pause_sec}"
                    if signature != self._loss_pause_signature:
                        risk_logger.critical(
                            "🧊 [SESSION LOSS STREAK] session_date=%s mode=%s; %d убыточных сделок подряд "
                            "в текущей торговой сессии; последний убыток=%s; "
                            "новые входы на паузе ещё %.0f сек.",
                            today.isoformat(), expected_mode, loss_streak,
                            latest_loss_at.isoformat(timespec="seconds"),
                            max(0.0, (pause_until - now).total_seconds()),
                        )
                        self._loss_pause_signature = signature
                    return _cache_result(False)
            self._loss_pause_signature = None
            self._trading_block_reason = None
            self._loss_streak_pause_until = None

            max_allowed_loss_money = self.initial_deposit * self.daily_loss_limit
            if total_daily_pnl_rub < 0.0 and abs(total_daily_pnl_rub) >= max_allowed_loss_money:
                if self.paper_diagnostic_mode and expected_mode == "PAPER":
                    _diagnostic_warning(
                        "daily_loss_limit", f"{today.isoformat()}:{max_allowed_loss_money:.2f}",
                        "[PAPER DIAGNOSTIC WOULD-TRIGGER] protection=DAILY_LOSS_LIMIT "
                        "daily_pnl=%.2f threshold=-%.2f enforcement=log_only; entries remain eligible.",
                        total_daily_pnl_rub, max_allowed_loss_money,
                    )
                else:
                    risk_logger.critical(
                        "🛑 [РИСК МЕНЕДЖЕР] Достигнут дневной лимит убытка: PnL=%.2f ₽, "
                        "лимит=-%.2f ₽. Новые входы заблокированы до следующей даты.",
                        total_daily_pnl_rub, max_allowed_loss_money,
                    )
                    self.block_trading = True
                    self._blocked_date = today
                    self._trading_block_reason = "DAILY_LOSS_LIMIT"
                    return _cache_result(False)
            elif self.paper_diagnostic_mode and expected_mode == "PAPER":
                self._paper_diagnostic_signatures.pop("daily_loss_limit", None)

            risk_logger.debug(
                "[MONEY MANAGEMENT] equity=%.2f ₽ HWM=%.2f ₽ drawdown=%.2f%% "
                "realized=%.2f ₽ open=%.2f ₽ daily=%.2f ₽ loss_streak=%d.",
                self.current_equity, self.high_water_mark,
                self.current_drawdown_pct * 100.0, self.realized_pnl,
                self.open_pnl, total_daily_pnl_rub, self._loss_streak_count,
            )
            return _cache_result(True)

        except Exception as exc:
            self._trading_block_reason = "RISK_CHECK_ERROR"
            self._loss_streak_pause_until = None
            risk_logger.critical(
                "Ошибка проверки Money Management/полного журнала: %s. "
                "Новые входы заблокированы (fail-closed).",
                exc, exc_info=True,
            )
            self.block_trading = True
            self._blocked_date = today
            return _cache_result(False)

    def calculate_lot_size_with_reason(
        self,
        ticker: str,
        current_price: float,
        atr_stop: float,
    ) -> tuple[int, str]:
        """Return affordable lots and a fail-closed diagnostic.

        Only confirmed Finam trade_lot_size metadata authorizes a new order;
        the static LOT_SIZES map is never used as a fallback.
        """
        symbol = str(ticker or "").strip().upper().split("@", 1)[0]
        try:
            price = float(current_price)
            stop = float(atr_stop)
            deposit = float(self.initial_deposit)
            risk_fraction = float(self.max_risk_per_trade)
        except (TypeError, ValueError, OverflowError):
            return 0, "POSITION_SIZE_INVALID_INPUT: цена, стоп или параметры риска некорректны."
        if (
            not all(math.isfinite(value) for value in (price, stop, deposit, risk_fraction))
            or price <= 0.0 or stop <= 0.0 or deposit <= 0.0 or risk_fraction < 0.0
        ):
            return 0, "POSITION_SIZE_INVALID_INPUT: цена, стоп или параметры риска вне допустимого диапазона."
        risk_per_share = abs(price - stop)
        if risk_per_share <= 0.0:
            return 0, "POSITION_SIZE_ZERO_STOP_DISTANCE: расстояние до стопа равно нулю."

        raw_lot_size = FINAM_TRADE_LOT_SIZES.get(symbol)
        if raw_lot_size is None:
            logging.getLogger("Piluitus.RiskManager").error(
                "Размер позиции заблокирован: подтверждённый Finam trade_lot_size для %s отсутствует; "
                "статический LOT_SIZES не используется для нового ордера.", symbol,
            )
            return 0, (
                f"LOT_SIZE_METADATA_MISSING: для {symbol} не получен подтверждённый "
                "Finam trade_lot_size; статический LOT_SIZES не используется."
            )
        try:
            lot_size = int(raw_lot_size)
        except (TypeError, ValueError, OverflowError):
            lot_size = 0
        if lot_size <= 0:
            return 0, f"LOT_SIZE_METADATA_INVALID: Finam trade_lot_size для {symbol} не положителен."

        try:
            max_single_pct = float(os.getenv("PILUITUS_MAX_SINGLE_POSITION_PCT", "0.03"))
        except (TypeError, ValueError, OverflowError):
            max_single_pct = 0.03
        if not math.isfinite(max_single_pct) or max_single_pct <= 0.0:
            max_single_pct = 0.03
        max_single_pct = min(max_single_pct, 0.03)

        risk_budget = max(0.0, deposit * risk_fraction)
        single_cap = deposit * max_single_pct
        risk_per_lot = risk_per_share * lot_size
        notional_per_lot = price * lot_size
        if not all(math.isfinite(value) for value in (risk_budget, single_cap, risk_per_lot, notional_per_lot)):
            return 0, "POSITION_SIZE_NONFINITE: расчёт риска или номинала дал неконечное значение."

        # Notional is checked first to identify symbols whose minimum exchange
        # lot cannot fit the configured single-position budget (e.g. VTBR).
        if notional_per_lot > single_cap + 1e-9:
            return 0, (
                "MIN_LOT_NOTIONAL_EXCEEDS_SINGLE_CAP: "
                f"{symbol} minimum lot={lot_size} shares, notional={notional_per_lot:.2f} ₽ "
                f"exceeds single-position cap={single_cap:.2f} ₽ "
                f"({max_single_pct * 100:.2f}% of deposit {deposit:.2f} ₽)."
            )
        if risk_per_lot > risk_budget + 1e-9:
            return 0, (
                "MIN_LOT_RISK_EXCEEDS_TRADE_RISK: "
                f"{symbol} minimum-lot stop risk={risk_per_lot:.2f} ₽ "
                f"exceeds per-trade risk budget={risk_budget:.2f} ₽."
            )
        if risk_per_lot <= 0.0 or notional_per_lot <= 0.0:
            return 0, "POSITION_SIZE_INVALID_LOT_ECONOMICS: риск или номинал лота не положителен."

        lots_by_risk = int(risk_budget // risk_per_lot)
        lots_by_notional = int(single_cap // notional_per_lot)
        approved = max(0, min(lots_by_risk, lots_by_notional))
        if approved <= 0:
            return 0, "NO_AFFORDABLE_LOT: минимальный лот не помещается в бюджет риска и лимит позиции."
        return approved, (
            f"SIZE_OK: {symbol} lots={approved}; lot_size={lot_size} shares; "
            f"risk_per_lot={risk_per_lot:.2f}/{risk_budget:.2f} ₽; "
            f"notional_per_lot={notional_per_lot:.2f}/{single_cap:.2f} ₽."
        )

    def calculate_lot_size(self, ticker: str, current_price: float, atr_stop: float) -> int:
        """Backward-compatible lot-count API."""
        lots, _reason = RiskManager.calculate_lot_size_with_reason(self, ticker, current_price, atr_stop)
        return lots

if __name__ == "__main__":
    emulator = RealMarketSimulator(uri="ws://127.0.0.1:8080/ws/frontend", batch_size=10)
    try:
        asyncio.run(emulator.generate_hft_stream())
    except KeyboardInterrupt:
        logger.info("🛑 Симулятор торгов успешно остановлен.")
