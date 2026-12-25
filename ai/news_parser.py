"""Backward-compatible alias for market.news_parser."""
import sys
from market import news_parser as _canonical_module

sys.modules[__name__] = _canonical_module
