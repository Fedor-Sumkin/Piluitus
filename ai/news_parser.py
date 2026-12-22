# ----------------------------------------------------------------------
# news_parser.py — RSS-конвейер новостей с детерминированной фильтрацией
# ----------------------------------------------------------------------
import asyncio
import logging
import json
import httpx
import re
import xml.etree.ElementTree as ET
from datetime import datetime
from db_manager import DBManager
from config import TICKERS_TO_TRADE, RSS_FEEDS as CONFIG_RSS_FEEDS

logger = logging.getLogger("Piluitus.NewsParser")

# ----------------------------------------------------------------------
class MarketNewsParser:
    RSS_FEEDS = CONFIG_RSS_FEEDS

    @staticmethod
    async def _fetch_single_feed(client: httpx.AsyncClient, url: str) -> list:
        feed_collected = []
        try:
            response = await client.get(url, timeout=8.0)
            if response.status_code != 200:
                return []

            raw_items = []  # RSS is parsed as XML; no model-generated parsing or fallback.

            if not raw_items:
                root = ET.fromstring(response.content)
                items = root.findall(".//item") or root.findall(".//{*}item")
                for item in items[:3]:
                    title_node = item.find("title") or item.find("{*}title")
                    desc_node  = (
                        item.find("description")
                        or item.find("{*}description")
                        or item.find("{*}summary")
                    )
                    title = (title_node.text.strip() if title_node is not None and title_node.text else "")
                    desc  = (desc_node.text.strip() if desc_node is not None and desc_node.text else "")
                    if title:
                        raw_items.append((title, desc))

            for title, desc in raw_items:
                feed_name = url.split('/')[-1].split('?')[0] or "news"
                feed_collected.append(
                    f"📡 Фид: {feed_name} | Заголовок: {title} | Описание: {desc[:1000]}"
                )
        except Exception as exc:
            logger.debug(f"RSS‑feed {url} пропущен: {exc}")
        return feed_collected

    @staticmethod
    async def fetch_raw_rss_http2() -> list:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/xml,text/xml,application/xhtml+xml",
        }

        async with httpx.AsyncClient(http2=True, headers=headers, follow_redirects=True) as client:
            tasks = [MarketNewsParser._fetch_single_feed(client, url) for url in MarketNewsParser.RSS_FEEDS]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            collected = []
            for res in results:
                if isinstance(res, list):
                    collected.extend(res)
            return collected
    @staticmethod
    def filter_news_deterministically(raw_news_list: list) -> list:
        """Filter RSS headlines with explicit ticker and event lexicons; no model calls."""
        if not raw_news_list:
            return []

        event_terms = (
            "дивиденд", "отчет", "отчёт", "прибыл", "убыт", "выручк", "прогноз",
            "сделк", "покуп", "продаж", "слияни", "поглощ", "байбек", "обратный выкуп",
            "дефолт", "банкрот", "санкц", "экспортн", "импортн", "регулятор",
            "ключев", "ставк", "инфляц", "размещени", "допэмисс", "капитализац",
            "результат", "контракт", "лицензи", "иск", "штраф", "приостанов",
            "dividend", "earnings", "revenue", "profit", "loss", "guidance",
            "acquisition", "merger", "buyback", "default", "sanction", "rate",
            "inflation", "contract", "regulatory", "outlook",
        )
        positive_terms = (
            "рост", "увелич", "улучш", "рекорд", "прибыл", "повыс", "одобр",
            "успеш", "positive", "growth", "increase", "upgrade", "beat", "profit",
        )
        negative_terms = (
            "сниж", "паден", "убыт", "ухудш", "дефолт", "штраф", "санкц",
            "отрицат", "negative", "decline", "cut", "downgrade", "miss", "loss",
        )
        ticker_patterns = [
            (ticker, re.compile(r"(?<![A-Z0-9])" + re.escape(ticker) + r"(?![A-Z0-9])"))
            for ticker in sorted(set(TICKERS_TO_TRADE), key=len, reverse=True)
        ]
        result: list[dict] = []
        seen: set[tuple[str, str]] = set()
        for raw_item in raw_news_list:
            raw = re.sub(r"\s+", " ", str(raw_item or "")).strip()
            if not raw:
                continue
            title_match = re.search(r"Заголовок:\\s*(.*?)(?:\\s+Описание:|$)", raw, re.IGNORECASE)
            desc_match = re.search(r"Описание:\\s*(.*)$", raw, re.IGNORECASE)
            title = (title_match.group(1).strip() if title_match else raw)[:500]
            description = (desc_match.group(1).strip() if desc_match else "")[:1200]
            text = (title + " " + description).casefold()
            if not any(term in text for term in event_terms):
                continue
            upper_text = (title + " " + description).upper()
            tickers = [ticker for ticker, pattern in ticker_patterns if pattern.search(upper_text)]
            macro_event = any(term in text for term in ("ключев", "ставк", "инфляц", "central bank", "interest rate"))
            if not tickers and not macro_event:
                continue
            ticker = tickers[0] if tickers else "MARKET"
            identity = (ticker, title.casefold())
            if identity in seen:
                continue
            seen.add(identity)
            positive = sum(text.count(term) for term in positive_terms)
            negative = sum(text.count(term) for term in negative_terms)
            sentiment = "POSITIVE" if positive > negative else "NEGATIVE" if negative > positive else "NEUTRAL"
            source_match = re.search(r"Фид:\s*([^|]+)", raw, re.IGNORECASE)
            result.append({
                "title": title,
                "ticker": ticker,
                "sentiment": sentiment,
                "impact_reason": "Детерминированное совпадение с корпоративным или макроэкономическим событием.",
                "source": source_match.group(1).strip() if source_match else "RSS",
                "time": datetime.now().strftime("%H:%M:%S"),
            })
        return result

    @staticmethod
    async def update_news_cycle(db: DBManager, broadcast_callback=None):
        logger.info("📰 Запуск фонового цикла парсинга новостей Мосбиржи...")
        while True:
            try:
                raw_articles = await MarketNewsParser.fetch_raw_rss_http2()
                if raw_articles:
                    filtered = MarketNewsParser.filter_news_deterministically(raw_articles)
                    
                    redis_inst = getattr(db, "redis", getattr(db, "_redis", None))
                    
                    if filtered:
                        # 1. Если пришли новые валидные новости — пишем их в Redis с TTL 12 часов
                        # Это защищает веб-панель от очистки, если следующий цикл завершится ошибкой источника RSS
                        if redis_inst is not None:
                            await redis_inst.set(
                                "piluitus:news:latest",
                                json.dumps(filtered, ensure_ascii=False),
                                ex=43200  # 12 часов автономного удержания вместо 5 минут
                            )
                        logger.info("📰 [NEWS] Успешно сохранено и обновлено %d новостей в Redis.", len(filtered))
                        
                        if broadcast_callback:
                            asyncio.create_task(
                                broadcast_callback(
                                    json.dumps({
                                        "type": "NEWS_UPDATE",
                                        "news": filtered,
                                    }, ensure_ascii=False)
                                )
                            )
                    else:
                        # 2. Если детерминированный фильтр не нашёл релевантных новостей,
                        # мы не затираем кэш, а продлеваем жизнь старым новостям, удерживая интерфейс стабильным
                        logger.warning("⚠️ Новые новости не прошли детерминированный фильтр. Удерживаем старый кэш в веб-панели.")
                        if redis_inst is not None:
                            existing_news = await redis_inst.get("piluitus:news:latest")
                            if existing_news:
                                await redis_inst.expire("piluitus:news:latest", 43200)
                                
            except Exception as exc:  
                logger.error(f"❌ Критическая ошибка в цикле новостей: {exc}")

            await asyncio.sleep(300)
