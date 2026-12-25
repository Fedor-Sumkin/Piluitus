import unittest
from market.news_parser import MarketNewsParser


class DeterministicNewsFilterTests(unittest.TestCase):
    def test_extracts_explicit_ticker_and_classifies_sentiment(self):
        rows = [
            "📡 Фид: test | Заголовок: SBER сообщил о росте прибыли и выручки | Описание: Компания увеличила прибыль."
        ]
        result = MarketNewsParser.filter_news_deterministically(rows)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["ticker"], "SBER")
        self.assertEqual(result[0]["sentiment"], "POSITIVE")

    def test_ignores_noise_and_unmatched_tickers(self):
        rows = [
            "📡 Фид: test | Заголовок: Хорошая погода сегодня | Описание: Солнечно.",
            "📡 Фид: test | Заголовок: XYZ сообщил о росте прибыли | Описание: XYZ расширяет бизнес.",
        ]
        self.assertEqual(MarketNewsParser.filter_news_deterministically(rows), [])

    def test_macro_event_can_be_kept_without_security_ticker(self):
        rows = [
            "📡 Фид: test | Заголовок: ЦБ изменил ключевую ставку | Описание: Решение по ставке."
        ]
        result = MarketNewsParser.filter_news_deterministically(rows)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["ticker"], "MARKET")

    def test_deduplicates_same_ticker_and_title(self):
        row = "📡 Фид: test | Заголовок: GAZP объявил дивиденды | Описание: Решение совета директоров."
        self.assertEqual(len(MarketNewsParser.filter_news_deterministically([row, row])), 1)


if __name__ == "__main__":
    unittest.main()
