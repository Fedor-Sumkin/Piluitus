import unittest

from strategy.worker_pool import effective_market_worker_count


class MarketWorkerPoolSizingTests(unittest.TestCase):
    def test_default_pool_is_three_workers(self):
        self.assertEqual(effective_market_worker_count(), 3)

    def test_configured_count_is_clamped_to_safe_bounds(self):
        self.assertEqual(effective_market_worker_count(99), 4)
        self.assertEqual(effective_market_worker_count(0), 1)
        self.assertEqual(effective_market_worker_count(-5), 1)

    def test_invalid_values_use_safe_defaults(self):
        self.assertEqual(effective_market_worker_count("invalid"), 3)
        self.assertEqual(effective_market_worker_count(True), 3)

    def test_hard_max_is_itself_bounded(self):
        self.assertEqual(effective_market_worker_count(4, hard_max=20), 4)
        self.assertEqual(effective_market_worker_count(4, hard_max=2), 2)


if __name__ == "__main__":
    unittest.main()
