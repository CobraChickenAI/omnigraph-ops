#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Truthful citation screening and relation audit emitter for external reference docs."""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from omnigraph_ops.pairwise import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main())
