"""Deprecated legacy RAG purge command.

The former implementation replaced the active knowledge base with hard-coded,
unmeasured trading rules and cleared the Redis cache. It is intentionally
disabled; runtime knowledge must be changed only through reviewed,
explicitly approved rules.
"""
from __future__ import annotations

import argparse
from collections.abc import Sequence


DISABLED_MESSAGE = (
    "DISABLED: this legacy command could overwrite the active knowledge base "
    "with obsolete hard-coded rules and clear Redis. Use the reviewed, "
    "explicitly approved rule workflow in tools/knowledge/merge_rules.py instead."
)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Legacy RAG purge is disabled to protect the active knowledge base."
    )
    parser.parse_args(argv)
    print(DISABLED_MESSAGE)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
