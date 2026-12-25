"""Backward-compatible alias for monitoring.dashboard_verdicts."""
import sys
from monitoring import dashboard_verdicts as _canonical_module

sys.modules[__name__] = _canonical_module
