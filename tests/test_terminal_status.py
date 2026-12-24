"""Tests for the isolated terminal status presentation module."""
import io
import unittest

from monitoring.terminal_status import TerminalStatusLine


class TerminalStatusLineTests(unittest.TestCase):
    def test_cell_width_counts_wide_unicode_characters(self):
        self.assertEqual(TerminalStatusLine._cell_width("AБ界"), 4)

    def test_truncate_cells_does_not_split_wide_character(self):
        self.assertEqual(TerminalStatusLine._truncate_cells("AБ界Z", 3), "AБ")

    def test_non_tty_stream_stays_silent(self):
        stream = io.StringIO()
        status = TerminalStatusLine(stream=stream)
        self.assertFalse(status.enabled)
        status.update("market")
        status.update_funnel("funnel")
        status.update_impulse("impulse")
        self.assertEqual(stream.getvalue(), "")

    def test_refresh_interval_has_lower_bound(self):
        status = TerminalStatusLine(stream=io.StringIO(), refresh_interval=0.001)
        self.assertEqual(status.refresh_interval, 0.05)


if __name__ == "__main__":
    unittest.main()
